# ============================================================
# IPTV 直播源自动测速合并脚本（同时输出 m3u + txt）
#
# 修复点：分类丢失
#   - parse_m3u 支持 group-title / tvg-group 的多种引号写法
#   - parse_txt 支持 "分组,#genre#"、"分组|#genre#"、
#     "分组,genre#"、"分组, #genre#" 等多种分组标记
#   - 日志打印分组统计，方便确认解析是否成功
# ============================================================

import asyncio
import re
from urllib.parse import urljoin
from collections import defaultdict, Counter
from datetime import datetime, timezone, timedelta
import aiohttp


# ---------------------- 全局配置 ----------------------

SOURCES_FILE = "sources.txt"
OUTPUT_M3U = "best_sorted.m3u"
OUTPUT_TXT = "best_sorted.txt"

MIN_SPEED_KB = 100
TIMEOUT = 20
CONCURRENCY = 80
READ_BYTES = 1024 * 100

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
}

FAIL_REASONS = {
    "http_status": 0,
    "timeout": 0,
    "low_speed": 0,
    "other": 0,
}


# ---------------------- 下载远程源 ----------------------

async def download_source(session, url):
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
    """
    解析标准 m3u / m3u8。
    分组提取更宽容：尝试多种属性名和引号写法。
    """
    entries = []
    extinf = None

    for line in [l.strip() for l in text.splitlines() if l.strip()]:
        if line.startswith("#EXTINF"):
            extinf = line
        elif line.startswith("#"):
            continue
        else:
            url = line if line.startswith("http") else urljoin(base_url, line)

            # 频道名
            if extinf and "," in extinf:
                name = extinf.rsplit(",", 1)[-1].strip()
            else:
                name = "Unknown"

            # 分组：尝试多种属性名和引号
            group = "未分组"
            if extinf:
                patterns = [
                    r'group-title="([^"]*)"',
                    r"group-title='([^']*)'",
                    r'tvg-group="([^"]*)"',
                    r"tvg-group='([^']*)'",
                    r'tvg-logo-group="([^"]*)"',
                ]
                for pat in patterns:
                    gm = re.search(pat, extinf)
                    if gm and gm.group(1).strip():
                        group = gm.group(1).strip()
                        break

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
    解析 TVBox / DIYP 风格的 txt。
    兼容以下分组标记写法：
        央视频道,#genre#
        央视频道|#genre#
        央视频道,genre#
        央视频道, #genre#
        央视频道， #genre#   （中文逗号）
    """
    entries = []
    group = "未分组"

    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue

        # 判断是否为分组标记行：包含 genre#（不分大小写）
        if "genre#" in line.lower():
            # 取 genre# 之前、逗号/竖线之前的内容作为分组名
            m = re.match(r"^\s*(.*?)\s*[,|]\s*#?genre#", line, re.IGNORECASE)
            if m:
                g = m.group(1).strip()
                # 去掉首尾可能的中文逗号/空格
                g = g.strip("，, ")
                if g and not g.startswith("#"):
                    group = g
            continue

        # 普通注释跳过
        if line.startswith("#"):
            continue

        # 频道名 + URL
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


# ---------------------- 自动识别 ----------------------

def parse_source(text, base_url):
    if "#EXTM3U" in text or "#EXTINF" in text:
        return parse_m3u(text, base_url)
    return parse_txt(text, base_url)


# ---------------------- 单条测速 ----------------------

async def test_stream(session, entry):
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

            chunk = await resp.content.read(READ_BYTES)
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


# ---------------------- 写 m3u ----------------------

def write_m3u(entries, now_str):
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


# ---------------------- 写 txt ----------------------

def write_txt(entries, now_str):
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
        # 1) 下载解析
        all_entries = []
        for su in source_urls:
            print(f"[拉取] {su}")
            text = await download_source(session, su)
            entries = parse_source(text, su)
            print(f"        解析到 {len(entries)} 条")
            all_entries.extend(entries)

        # 1.5) 分组统计（诊断分类是否成功解析）
        group_counts = Counter(e.get("group", "未分组") for e in all_entries)
        print(f"[分组统计] 共 {len(group_counts)} 个分组，前 30 个：")
        for g, cnt in group_counts.most_common(30):
            print(f"    {g}: {cnt}")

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

        # 4) 过滤排序
        ok = [r for r in results if r]
        ok.sort(key=lambda x: x["speed"], reverse=True)
        print(f"[结果] 可用 {len(ok)} / {len(all_entries)}")
        print(
            f"[失败原因] HTTP状态异常={FAIL_REASONS['http_status']} "
            f"超时={FAIL_REASONS['timeout']} "
            f"低速={FAIL_REASONS['low_speed']} "
            f"其他={FAIL_REASONS['other']}"
        )

        # 4.5) 可用源的分组统计
        ok_group_counts = Counter(e.get("group", "未分组") for e in ok)
        print(f"[可用分组] 共 {len(ok_group_counts)} 个分组，前 30 个：")
        for g, cnt in ok_group_counts.most_common(30):
            print(f"    {g}: {cnt}")

        # 5) 北京时间
        tz_cn = timezone(timedelta(hours=8))
        now_str = datetime.now(tz_cn).strftime("%Y-%m-%d %H:%M:%S")

        # 6) 输出
        write_m3u(ok, now_str)
        print(f"[完成] 已写入 {OUTPUT_M3U}")
        write_txt(ok, now_str)
        print(f"[完成] 已写入 {OUTPUT_TXT}")


if __name__ == "__main__":
    asyncio.run(main())
