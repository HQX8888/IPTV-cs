# ============================================================
# IPTV 直播源自动测速合并脚本（严格版 + 保留原分组顺序 + 源名称 + 隐藏分组）
#
# 功能：
#   1. sources.txt 支持 "名字|URL"、"名字,URL"、"纯URL" 三种写法
#   2. 日志里按源名称显示拉取结果
#   3. 记录原文件分组出现顺序，输出时按原顺序
#   4. 严格测速：速度阈值 + m3u8 分片可达性验证
#   5. 支持从 .github/workflows/hide_groups.txt 读取隐藏规则，
#      匹配到的分组不会出现在输出文件里
#   6. 同时输出 best_sorted.m3u 和 best_sorted.txt
#   7. 顶部有可见的“更新时间”分组
# ============================================================

import asyncio
import re
import fnmatch
from urllib.parse import urljoin
from collections import defaultdict, Counter
from datetime import datetime, timezone, timedelta
import aiohttp


# ---------------------- 全局配置 ----------------------

SOURCES_FILE = "sources.txt"
OUTPUT_M3U = "best_sorted.m3u"
OUTPUT_TXT = "best_sorted.txt"
HIDE_GROUPS_FILE = ".github/workflows/hide_groups.txt"   # 隐藏分组配置

MIN_SPEED_KB = 80                     # 最低速度阈值
TIMEOUT = 15                          # 单条测速超时（秒）
CONCURRENCY = 60                      # 并发数
READ_BYTES = 50 * 1024                # 测速读取字节数（50KB）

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
    "seg_fail": 0,
    "other": 0,
}


# ---------------------- 隐藏分组配置 ----------------------

def load_hide_patterns():
    """读取 hide_groups.txt，返回 pattern 列表。文件不存在返回空列表。"""
    try:
        with open(HIDE_GROUPS_FILE, encoding="utf-8") as f:
            patterns = []
            for line in f:
                line = line.strip()
                if line and not line.startswith("#"):
                    patterns.append(line)
            return patterns
    except FileNotFoundError:
        return []


def is_group_hidden(group, patterns):
    """判断某个分组是否匹配任一隐藏 pattern。支持 * 通配。"""
    if not patterns:
        return False
    g = group or "未分组"
    return any(fnmatch.fnmatchcase(g, pat) for pat in patterns)


# ---------------------- 解析 sources.txt 的一行 ----------------------

def parse_sources_line(line):
    """
    解析 sources.txt 中的一行。
    支持三种写法：
        名字|URL      （推荐，名字里可以带逗号）
        名字,URL      （兼容，名字里不能有逗号）
        纯 URL        （兼容，名字显示为"未命名源"）
    """
    line = line.strip()
    if not line or line.startswith("#"):
        return None

    if "|" in line:
        name, _, url = line.partition("|")
        name = name.strip()
        url = url.strip()
        if url.startswith("http"):
            return (name or "未命名源", url)
        return None

    parts = re.split(r"[,，]\s*", line, maxsplit=1)
    if len(parts) == 2 and parts[1].startswith("http"):
        return (parts[0].strip() or "未命名源", parts[1].strip())

    if line.startswith("http"):
        return ("未命名源", line)

    return None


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

            # 情况 1：m3u8 索引
            if len(chunk) < READ_BYTES and chunk.lstrip().startswith(b"#EXTM3U"):
                text = chunk.decode("utf-8", errors="ignore")
                seg_url = extract_segment(text, str(resp.url))
                if not seg_url:
                    FAIL_REASONS["seg_fail"] += 1
                    return None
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

                entry["speed"] = 100.0
                entry["latency"] = elapsed
                return entry

            # 情况 2：读到不满但不是索引 → 淘汰
            if len(chunk) < READ_BYTES:
                FAIL_REASONS["other"] += 1
                return None

            # 情况 3：真流，按速度判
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


# ---------------------- 写 txt（保留原分组顺序） ----------------------

def write_txt(entries, now_str, group_order=None):
    groups = defaultdict(list)
    for e in entries:
        groups[e.get("group") or "未分组"].append(e)

    if group_order:
        ordered = [g for g in group_order if g in groups]
        for g in list(groups.keys()):
            if g not in ordered:
                ordered.append(g)
    else:
        ordered = list(groups.keys())

    with open(OUTPUT_TXT, "w", encoding="utf-8") as f:
        f.write("更新时间,#genre#\n")
        f.write(f"📅 {now_str} 可用{len(entries)}条,http://0.0.0.0/\n")
        for group in ordered:
            items = groups[group]
            safe_group = group.replace(",", " ").strip() or "未分组"
            f.write(f"{safe_group},#genre#\n")
            for e in items:
                f.write(f'{e["name"]},{e["url"]}\n')


# ---------------------- 主流程 ----------------------

async def main():
    # 读取源清单
    source_items = []
    try:
        with open(SOURCES_FILE, encoding="utf-8") as f:
            for raw in f:
                r = parse_sources_line(raw)
                if r:
                    source_items.append(r)
    except FileNotFoundError:
        print(f"[错误] 找不到 {SOURCES_FILE}")
        return

    if not source_items:
        print("[错误] sources.txt 里没有有效地址")
        return

    print(f"[源清单] 共 {len(source_items)} 个地址")
    for idx, (name, url) in enumerate(source_items, 1):
        print(f"    {idx}. {name} -> {url}")

    # 读取隐藏分组配置
    hide_patterns = load_hide_patterns()
    if hide_patterns:
        print(f"[隐藏分组] 共 {len(hide_patterns)} 条规则：{hide_patterns}")
    else:
        print("[隐藏分组] 未配置隐藏规则（hide_groups.txt 不存在或为空）")

    async with aiohttp.ClientSession() as session:
        # 1) 下载解析
        all_entries = []
        for name, su in source_items:
            print(f"[拉取] {name}: {su}")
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

        # 1.6) 记录原文件分组出现顺序
        group_order = []
        group_set = set()
        for e in all_entries:
            g = e.get("group") or "未分组"
            if g not in group_set:
                group_set.add(g)
                group_order.append(g)
        print(f"[分组顺序] 原文件顺序：{group_order[:15]}{'...' if len(group_order) > 15 else ''}")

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

        # 4.1) 应用隐藏分组过滤
        if hide_patterns:
            before = len(ok)
            ok = [e for e in ok if not is_group_hidden(e.get("group"), hide_patterns)]
            hidden = before - len(ok)
            print(f"[隐藏分组] 过滤掉 {hidden} 条，剩余 {len(ok)} 条")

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

        # 6) 输出（已应用隐藏过滤）
        write_m3u(ok, now_str)
        print(f"[完成] 已写入 {OUTPUT_M3U}")
        write_txt(ok, now_str, group_order)
        print(f"[完成] 已写入 {OUTPUT_TXT}")


if __name__ == "__main__":
    asyncio.run(main())
