# ============================================================
# IPTV 直播源自动测速合并脚本（同时输出 m3u + txt）
#
# 流程：
#   1. 读取 sources.txt 里的远程 m3u / txt 地址
#   2. 下载并解析成统一条目（名称 + URL + 分组 + EXTINF）
#   3. 按 URL 去重
#   4. 并发测速（m3u8 索引会二次解析分片测速，避免误杀）
#   5. 按速度从高到低排序
#   6. 同时生成：
#        - best_sorted.m3u  （标准 m3u，通用播放器）
#        - best_sorted.txt  （TVBox / DIYP 的 #genre# 格式）
#   7. 两个文件顶部都有可见的“更新时间”分组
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

MIN_SPEED_KB = 50                     # 最低速度阈值 KB/s
TIMEOUT = 25                          # 单条测速超时（秒）
CONCURRENCY = 50                      # 并发数
READ_BYTES = 1024 * 100               # 分片测速读取字节数（100KB）

# 伪装浏览器 UA，避免源站拒绝默认 aiohttp UA
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
}

# 失败原因计数器，用于诊断
FAIL_REASONS = {
    "http_status": 0,   # 返回非 200/206（403、404 等）
    "timeout": 0,       # 超时
    "low_speed": 0,     # 能连但速度低于阈值
    "other": 0,         # 其他异常
}


# ---------------------- 下载远程源 ----------------------

async def download_source(session, url):
    """下载远程源文本，失败返回空字符串，不影响其他源。"""
    try:
        async with session.get(
            url,
            timeout=aiohttp.ClientTimeout(total=30),
            headers=HEADERS,
        ) as resp:
            if resp.status == 200:
                return await resp.text(errors="ignore")
            print(f"[下载失败] HTTP {resp.status}: {url}")
    except Exception as e:
        print(f"[下载异常] {url}: {e}")
    return ""


# ---------------------- 解析 m3u ----------------------

def parse_m3u(text, base_url):
    """解析标准 m3u / m3u8，提取频道名和 group-title 分组。"""
    entries = []
    extinf = None

    for line in [l.strip() for l in text.splitlines() if l.strip()]:
        if line.startswith("#EXTINF"):
            extinf = line
        elif line.startswith("#"):
            continue
        else:
            url = line if line.startswith("http") else urljoin(base_url, line)

            if extinf and "," in extinf:
                name = extinf.rsplit(",", 1)[-1].strip()
            else:
                name = "Unknown"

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

        if line.endswith(",genre#"):
            group = line.rsplit(",", 1)[0].strip() or "未分组"
            continue

        parts = re.split(r"[,|]\s*", line, maxsplit=1)
        if len(parts) == 2 and parts[1].startswith("http"):
            name, url = parts[0].strip(), parts[1].strip()
        elif line.startswith("http"):
            name, url = "未命名", line
        else:
            continue

        if not url.startswith("http"):
            url = urljoin(base_url, url)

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


# ---------------------- 从 m3u8 索引提取分片 URL ----------------------

def extract_segment(m3u8_text, base_url):
    """从 m3u8 文本中提取第一个分片地址（.ts / .m4s / 子 m3u8）。"""
    for line in m3u8_text.splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            return urljoin(base_url, line)
    return None


# ---------------------- 单条测速（两阶段） ----------------------

async def test_stream(session, entry):
    """
    两阶段测速：
      1. 先 GET 源地址，读前 4KB 判断是不是 m3u8 索引
      2. 如果是 m3u8 索引，解析出第一个分片 URL，对分片测速
      3. 如果不是索引（直接是流），继续读满 READ_BYTES 后算速度
    """
    try:
        start = asyncio.get_event_loop().time()
        async with session.get(
            entry["url"],
            timeout=aiohttp.ClientTimeout(total=TIMEOUT),
            headers=HEADERS,
            allow_redirects=True,
        ) as resp:
            if resp.status not in (200, 206):
                FAIL_REASONS["http_status"] += 1
                return None

            head = await resp.content.read(4096)
            if not head:
                FAIL_REASONS["other"] += 1
                return None

            # 判断是不是 m3u8 索引
            if head.lstrip().startswith(b"#EXTM3U"):
                text = head.decode("utf-8", errors="ignore")
                seg_url = extract_segment(text, str(resp.url))
                if not seg_url:
                    FAIL_REASONS["other"] += 1
                    return None

                # 对分片重新测速
                start2 = asyncio.get_event_loop().time()
                try:
                    async with session.get(
                        seg_url,
                        timeout=aiohttp.ClientTimeout(total=TIMEOUT),
                        headers=HEADERS,
                        allow_redirects=True,
                    ) as resp2:
                        if resp2.status not in (200, 206):
                            FAIL_REASONS["http_status"] += 1
                            return None
                        chunk = await resp2.content.read(READ_BYTES)
                        elapsed = asyncio.get_event_loop().time() - start2
                except asyncio.TimeoutError:
                    FAIL_REASONS["timeout"] += 1
                    return None
            else:
                # 不是索引，直接是流，继续读满
                remaining = READ_BYTES - len(head)
                if remaining > 0:
                    try:
                        more = await resp.content.read(remaining)
                    except asyncio.TimeoutError:
                        FAIL_REASONS["timeout"] += 1
                        return None
                    chunk = head + more
                else:
                    chunk = head
                elapsed = asyncio.get_event_loop().time() - start

            if elapsed <= 0 or not chunk:
                FAIL_REASONS["other"] += 1
                return None

            speed = len(chunk) / elapsed / 1024
            if speed < MIN_SPEED_KB:
                FAIL_REASONS["low_speed"] += 1
                return None

            entry["speed"] = speed
            entry["latency"] = elapsed
            return entry

    except asyncio.TimeoutError:
        FAIL_REASONS["timeout"] += 1
        return None
    except Exception:
        FAIL_REASONS["other"] += 1
        return None


# ---------------------- 写 m3u 文件 ----------------------

def write_m3u(entries, now_str):
    """输出标准 m3u，顶部带可见的“更新时间”伪频道。"""
    with open(OUTPUT_M3U, "w", encoding="utf-8") as f:
        f.write("#EXTM3U\n")
        f.write(
            f'#EXTINF:-1 group-title="更新时间",'
            f'📅 {now_str} 可用{len(entries)}条\n'
        )
        f.write("http://0.0.0.0/\n")
        for e in entries:
            extinf = e["extinf"] or f'#EXTINF:-1,{e["name"]}'
            f.write(extinf + "\n")
            f.write(e["url"] + "\n")


# ---------------------- 写 txt 文件 ----------------------

def write_txt(entries, now_str):
    """按分组输出 TVBox / DIYP 格式，顶部带可见的“更新时间”分组。"""
    groups = defaultdict(list)
    for e in entries:
        groups[e.get("group") or "未分组"].append(e)

    with open(OUTPUT_TXT, "w", encoding="utf-8") as f:
        f.write("更新时间,#genre#\n")
        f.write(f"📅 {now_str} 可用{len(entries)}条,http://0.0.0.0/\n")
        for group, items in groups.items():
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

        # 2) URL 去重
        seen = set()
        unique_entries = []
        for e in all_entries:
            if e["url"] not in seen:
                seen.add(e["url"])
                unique_entries.append(e)
        print(f"[去重] {len(all_entries)} → {len(unique_entries)} 条")
        all_entries = unique_entries

        print(f"[汇总] 共 {len(all_entries)} 条，开始测速...")

        # 3) 并发测速
        sem = asyncio.Semaphore(CONCURRENCY)

        async def bounded(e):
            async with sem:
                return await test_stream(session, e)

        results = await asyncio.gather(*[bounded(e) for e in all_entries])

        # 4) 过滤 + 按速度排序
        ok = [r for r in results if r]
        ok.sort(key=lambda x: x["speed"], reverse=True)
        print(f"[结果] 可用 {len(ok)} / {len(all_entries)}")
        print(
            f"[失败原因] HTTP状态异常={FAIL_REASONS['http_status']} "
            f"超时={FAIL_REASONS['timeout']} "
            f"低速={FAIL_REASONS['low_speed']} "
            f"其他={FAIL_REASONS['other']}"
        )

        # 5) 北京时间
        tz_cn = timezone(timedelta(hours=8))
        now_str = datetime.now(tz_cn).strftime("%Y-%m-%d %H:%M:%S")

        # 6) 同时输出两种格式
        write_m3u(ok, now_str)
        print(f"[完成] 已写入 {OUTPUT_M3U}")
        write_txt(ok, now_str)
        print(f"[完成] 已写入 {OUTPUT_TXT}")


if __name__ == "__main__":
    asyncio.run(main())
