# ============================================================
# IPTV 直播源自动测速合并脚本（同时输出 m3u + txt）
#
# 流程：
#   1. 读取 sources.txt 里的远程 m3u / txt 地址
#   2. 下载并解析成统一条目（名称 + URL + 分组 + EXTINF）
#   3. 并发测速，过滤低速 / 失效源
#   4. 按速度从高到低排序
#   5. 同时生成：
#        - best_sorted.m3u  （标准 m3u，通用播放器）
#        - best_sorted.txt  （TVBox / DIYP 的 #genre# 格式）
#   6. 两个文件顶部都有可见的“更新时间”分组，
#      显示本次运行的北京时间 + 可用源数量
#
# 依赖：aiohttp（workflow 中 pip install）
# ============================================================

import asyncio
import re
from urllib.parse import urljoin
from collections import defaultdict
from datetime import datetime, timezone, timedelta
import aiohttp


# ---------------------- 全局配置 ----------------------

SOURCES_FILE = "sources.txt"          # 源地址清单
OUTPUT_M3U = "best_sorted.m3u"        # 输出的 m3u 文件
OUTPUT_TXT = "best_sorted.txt"        # 输出的 txt 文件

MIN_SPEED_KB = 500                    # 最低速度阈值 KB/s
TIMEOUT = 15                          # 单条测速超时（秒）
CONCURRENCY = 50                      # 并发数
READ_BYTES = 1024 * 100               # 测速读取字节数（100KB）


# ---------------------- 下载远程源 ----------------------

async def download_source(session, url):
    """下载远程源文本，失败返回空字符串，不影响其他源。"""
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            if resp.status == 200:
                return await resp.text(errors="ignore")
            print(f"[下载失败] HTTP {resp.status}: {url}")
    except Exception as e:
        print(f"[下载异常] {url}: {e}")
    return ""


# ---------------------- 解析 m3u ----------------------

def parse_m3u(text, base_url):
    """
    解析标准 m3u / m3u8。
    提取频道名和 group-title 分组，供 txt 输出复用。
    """
    entries = []
    extinf = None

    for line in [l.strip() for l in text.splitlines() if l.strip()]:
        if line.startswith("#EXTINF"):
            extinf = line
        elif line.startswith("#"):
            continue
        else:
            # 处理可能的相对地址
            url = line if line.startswith("http") else urljoin(base_url, line)

            # 提取频道名：取 #EXTINF 行最后一个逗号后面的内容
            if extinf and "," in extinf:
                name = extinf.rsplit(",", 1)[-1].strip()
            else:
                name = "Unknown"

            # 提取 group-title 分组名
            gm = re.search(r'group-title="([^"]*)"', extinf or "")
            group = gm.group(1).strip() if gm and gm.group(1).strip() else "未分组"

            entries.append({
                "name": name,
                "url": url,
                "extinf": extinf or "",
                "group": group,
            })
            extinf = None

    return entries


# ---------------------- 解析 txt ----------------------

def parse_txt(text, base_url):
    """
    解析 TVBox / DIYP 风格的 txt：
        分组名,#genre#
        频道名,URL
    同时兼容纯 URL 列表和竖线分隔。
    """
    entries = []
    group = "未分组"

    for line in [l.strip() for l in text.splitlines() if l.strip()]:
        if line.startswith("#"):
            continue

        # 分组标记：xxx,#genre#
        if line.endswith(",genre#"):
            group = line.rsplit(",", 1)[0].strip() or "未分组"
            continue

        # 频道名 + URL（逗号或竖线分隔）
        parts = re.split(r"[,|]\s*", line, maxsplit=1)
        if len(parts) == 2 and parts[1].startswith("http"):
            name, url = parts[0].strip(), parts[1].strip()
        elif line.startswith("http"):
            name, url = "未命名", line
        else:
            continue

        if not url.startswith("http"):
            url = urljoin(base_url, url)

        # 补一条标准 EXTINF，方便 m3u 输出时格式统一
        entries.append({
            "name": name,
            "url": url,
            "extinf": f'#EXTINF:-1 group-title="{group}",{name}',
            "group": group,
        })

    return entries


# ---------------------- 自动识别格式 ----------------------

def parse_source(text, base_url):
    """出现 #EXTM3U / #EXTINF 视为 m3u，否则按 txt 处理。"""
    if "#EXTM3U" in text or "#EXTINF" in text:
        return parse_m3u(text, base_url)
    return parse_txt(text, base_url)


# ---------------------- 单条测速 ----------------------

async def test_stream(session, entry):
    """
    读取前 READ_BYTES 字节估算速度。
    达标返回 entry（补充 speed/latency 字段），否则返回 None。
    """
    try:
        start = asyncio.get_event_loop().time()
        async with session.get(
            entry["url"],
            timeout=aiohttp.ClientTimeout(total=TIMEOUT),
        ) as resp:
            if resp.status not in (200, 206):
                return None

            chunk = await resp.content.read(READ_BYTES)
            elapsed = asyncio.get_event_loop().time() - start

            if elapsed <= 0 or not chunk:
                return None

            # 速度计算：字节数 / 秒 / 1024 = KB/s
            speed = len(chunk) / elapsed / 1024
            if speed < MIN_SPEED_KB:
                return None

            entry["speed"] = speed
            entry["latency"] = elapsed
            return entry
    except Exception:
        return None


# ---------------------- 写 m3u 文件 ----------------------

def write_m3u(entries, now_str):
    """
    输出标准 m3u。
    顶部增加一条可见的“更新时间”伪频道：
      - 播放器按 group-title 归到“更新时间”分组
      - 频道名显示日期 / 时间 / 可用数量
      - URL 用占位地址，点播不了，仅用于展示信息
    """
    with open(OUTPUT_M3U, "w", encoding="utf-8") as f:
        f.write("#EXTM3U\n")

        # 可见的更新时间伪频道
        f.write(
            f'#EXTINF:-1 group-title="更新时间",'
            f'📅 {now_str} 可用{len(entries)}条\n'
        )
        f.write("http://0.0.0.0/\n")

        # 真正的频道
        for e in entries:
            extinf = e["extinf"] or f'#EXTINF:-1,{e["name"]}'
            f.write(extinf + "\n")
            f.write(e["url"] + "\n")


# ---------------------- 写 txt 文件 ----------------------

def write_txt(entries, now_str):
    """
    按分组输出 TVBox / DIYP 格式。
    顶部增加一个可见的“更新时间”分组：
      - 分组名：更新时间
      - 频道名（逗号前）：📅 日期 时间 可用N条
      - URL（逗号后）：占位地址
    TVBox 只显示逗号前的频道名，所以日期数量必须写在逗号前。
    """
    groups = defaultdict(list)
    for e in entries:
        groups[e.get("group") or "未分组"].append(e)

    with open(OUTPUT_TXT, "w", encoding="utf-8") as f:
        # 顶部：可见的“更新时间”分组
        f.write("更新时间,#genre#\n")
        f.write(f"📅 {now_str} 可用{len(entries)}条,http://0.0.0.0/\n")

        # 真正的频道分组
        for group, items in groups.items():
            # 防止分组名含逗号破坏格式
            safe_group = group.replace(",", " ").strip() or "未分组"
            f.write(f"{safe_group},#genre#\n")
            for e in items:
                f.write(f'{e["name"]},{e["url"]}\n')


# ---------------------- 主流程 ----------------------

async def main():
    # 读取源地址清单
    try:
        with open(SOURCES_FILE, encoding="utf-8") as f:
            source_urls = [
                l.strip() for l in f
                if l.strip() and not l.startswith("#")
            ]
    except FileNotFoundError:
        print(f"[错误] 找不到 {SOURCES_FILE}")
        return

    if not source_urls:
        print("[错误] sources.txt 里没有有效地址")
        return

    async with aiohttp.ClientSession() as session:
        # 1) 下载并解析所有源
        all_entries = []
        for su in source_urls:
            print(f"[拉取] {su}")
            text = await download_source(session, su)
            entries = parse_source(text, su)
            print(f"        解析到 {len(entries)} 条")
            all_entries.extend(entries)

        print(f"[汇总] 共 {len(all_entries)} 条，开始测速...")

        # 2) 并发测速（信号量限流）
        sem = asyncio.Semaphore(CONCURRENCY)

        async def bounded(e):
            async with sem:
                return await test_stream(session, e)

        results = await asyncio.gather(*[bounded(e) for e in all_entries])

        # 3) 过滤 + 按速度从高到低排序
        ok = [r for r in results if r]
        ok.sort(key=lambda x: x["speed"], reverse=True)
        print(f"[结果] 可用 {len(ok)} / {len(all_entries)}")

        # 4) 生成北京时间字符串（不依赖 runner 系统时区）
        tz_cn = timezone(timedelta(hours=8))
        now_str = datetime.now(tz_cn).strftime("%Y-%m-%d %H:%M:%S")

        # 5) 同时输出两种格式
        write_m3u(ok, now_str)
        print(f"[完成] 已写入 {OUTPUT_M3U}")

        write_txt(ok, now_str)
        print(f"[完成] 已写入 {OUTPUT_TXT}")


if __name__ == "__main__":
    asyncio.run(main())
