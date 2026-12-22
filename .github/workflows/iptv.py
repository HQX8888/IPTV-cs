# ============================================================
# IPTV 直播源自动测速合并脚本（严格版）
#
# 相对上一版收紧的地方：
#   - MIN_SPEED_KB 从 20 提到 80
#   - READ_BYTES 从 8KB 提到 50KB
#   - 小文件（m3u8 索引）不再直接通过，改为解析第一个分片
#     并验证分片能返回 200，索引在但分片挂的直接淘汰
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

MIN_SPEED_KB = 150                     # 最低速度阈值（20 → 80，更严格）
TIMEOUT = 15                          # 单条测速超时（秒）
CONCURRENCY = 60                      # 并发数
READ_BYTES = 50 * 1024                # 测速读取字节数（8KB → 50KB）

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
    "seg_fail": 0,      # 新增：索引在但分片不可达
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
            group = "未分组"
            if extinf:
                for pat in [
                    r'group-title="([^"]*)"',
                    r"group-title='([^']*)'",
                    r'tvg-group="([^"]*)"',
                    r"tvg-group='([^']*)'",
                ]:
                    gm = re.search(pat, extinf)
                    if gm and gm.group(1).strip():
                        group = gm.group(1).strip()
                        break
            entries.append({
                "name": name, "url": url,
                "extinf": extinf or "", "group": group,
            })
            extinf = None
    return entries


# ---------------------- 解析 txt ----------------------

def parse_txt(text, base_url):
    entries = []
    group = "未分组"
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if re.search(r"[,，|]\s*#?genre#\s*$", line, re.IGNORECASE):
            m = re.match(r"^\s*(.*?)\s*[,，|]\s*#?genre#", line, re.IGNORECASE)
            if m:
                g = m.group(1).strip().strip("，, ")
                if g and not g.startswith("#"):
                    group = g
            continue
        if line.startswith("#"):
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
            "name": name, "url": url,
            "extinf": f'#EXTINF:-1 group-title="{group}",{name}',
            "group": group,
        })
    return entries


# ---------------------- 自动识别 ----------------------

def parse_source(text, base_url):
    if "#EXTM3U" in text or "#EXTINF" in text:
        return parse_m3u(text, base_url)
    return parse_txt(text, base_url)


# ---------------------- 从 m3u8 提取第一个分片 ----------------------

def extract_segment(m3u8_text, base_url):
    for line in m3u8_text.splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            return urljoin(base_url, line)
    return None


# ---------------------- 单条测速（严格版） ----------------------

async def test_stream(session, entry):
    """
    严格逻辑：
      - 读到不满 READ_BYTES 且内容是 #EXTM3U 开头：m3u8 索引
        → 解析第一个分片，验证分片返回 200 且能读到数据
        → 分片挂的索引直接淘汰（seg_fail）
      - 读到不满 READ_BYTES 但不是索引：小文本/错误页 → 淘汰
      - 读满 READ_BYTES：真流 → 按 80 KB/s 判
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

            chunk = await resp.content.read(READ_BYTES)
            elapsed = asyncio.get_event_loop().time() - start

            if not chunk:
                FAIL_REASONS["other"] += 1
                return None

            # 情况 1：读到不满，且以 #EXTM3U 开头 → m3u8 索引
            if len(chunk) < READ_BYTES and chunk.lstrip().startswith(b"#EXTM3U"):
                text = chunk.decode("utf-8", errors="ignore")
                seg_url = extract_segment(text, str(resp.url))
                if not seg_url:
                    FAIL_REASONS["seg_fail"] += 1
                    return None
                # 验证分片可达（只读 1KB，不测速）
                try:
                    async with session.get(
                        seg_url,
                        timeout=aiohttp.ClientTimeout(total=TIMEOUT),
                        headers=HEADERS,
                        allow_redirects=True,
                    ) as r2:
                        if r2.status not in (200, 206):
                            FAIL_REASONS["seg_fail"] += 1
                            return None
                        test_chunk = await r2.content.read(1024)
                        if not test_chunk:
                            FAIL_REASONS["seg_fail"] += 1
                            return None
                except asyncio.TimeoutError:
                    FAIL_REASONS["seg_fail"] += 1
                    return None
                except Exception:
                    FAIL_REASONS["seg_fail"] += 1
                    return None

                # 索引 + 分片都可达，给中等分
                entry["speed"] = 100.0
                entry["latency"] = elapsed
                return entry

            # 情况 2：读到不满，但不是 m3u8 索引 → 小文本/错误页，淘汰
            if len(chunk) < READ_BYTES:
                FAIL_REASONS["other"] += 1
                return None

            # 情况 3：读满，真流，按速度判
            if elapsed <= 0:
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
            g_cnt = Counter(e.get("group", "未分组") for e in entries)
            print(f"        解析到 {len(entries)} 条，{len(g_cnt)} 个分组")
            all_entries.extend(entries)

        # 1.5) 分组统计
        group_counts = Counter(e.get("group", "未分组") for e in all_entries)
        print(f"[分组统计] 共 {len(group_counts)} 个分组，前 20 个：")
        for g, cnt in group_counts.most_common(20):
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
            f"分片失败={FAIL_REASONS['seg_fail']} "
            f"其他={FAIL_REASONS['other']}"
        )

        # 4.5) 可用分组统计
        ok_group_counts = Counter(e.get("group", "未分组") for e in ok)
        print(f"[可用分组] 共 {len(ok_group_counts)} 个分组，前 20 个：")
        for g, cnt in ok_group_counts.most_common(20):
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
