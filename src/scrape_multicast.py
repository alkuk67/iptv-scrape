#!/usr/bin/env python3
"""
Scrape surviving hotel IPTV multicast sources from foodieguide.com.
Only fetches sources with survival_days > 0 (hotels, not new).
Supports incremental caching for unchanged sources, early pagination stop,
single browser reuse, atomic JSON writes, and GitHub Actions friendly limits.
"""

from __future__ import annotations

import argparse
import html as htmlmod
import json
import logging
import os
import random
import re
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlencode, urlparse

from lxml import etree, html as lxml_html
from playwright.sync_api import sync_playwright

# -- Config (override via env vars or CLI flags) --
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data")
OUTPUT_SOURCES = os.path.join(DATA_DIR, "multicast_sources_filtered.json")
OUTPUT_CHANNELS = os.path.join(DATA_DIR, "channels_all.json")
OUTPUT_ALIVE = os.path.join(DATA_DIR, "channels_alive.json")
LOG_FILE = os.path.join(DATA_DIR, "scraper.log")

BASE_URL = "http://www.foodieguide.com/iptvsearch"
MAX_LIST_PAGES = int(os.getenv("MAX_LIST_PAGES", "5"))
MAX_PAGES_PER_SOURCE = int(os.getenv("MAX_PAGES_PER_SOURCE", "10"))
CACHE_REFRESH_DAYS = int(os.getenv("CACHE_REFRESH_DAYS", "7"))

MIN_DELAY_PAGE = 5.0
MAX_DELAY_PAGE = 10.0
MIN_DELAY_SOURCE = 5.0
MAX_DELAY_SOURCE = 10.0
EXTRA_DELAY_EVERY_N_PAGES = 10
MIN_EXTRA_DELAY = 30.0
MAX_EXTRA_DELAY = 60.0

DELAY_INIT = 3.0
MAX_LIST_RETRIES = 3
MAX_SESSION_SECS = 600
MAX_TOTAL_SECS = int(os.getenv("MAX_TOTAL_SECS", "1200"))
PLAYWRIGHT_TIMEOUT = 90000

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

# Compiled patterns & labels
LOC_RE = re.compile(
    r"(山东省|上海市|安徽省|四川省|浙江省|江苏省|广东省|重庆市|山西省|湖北省|湖南省|福建省|江西省|"
    r"河南省|河北省|辽宁省|吉林省|黑龙江省|云南省|贵州省|陕西省|甘肃省|青海省|台湾|内蒙古|广西|"
    r"西藏|宁夏|新疆|北京|天津|香港)"
)
OP_RE = re.compile(r"(电信|联通|移动)")
INT_BOLD_RE = re.compile(r"<b>\s*(\d+)\s*</b>")
DATETIME_RE = re.compile(r"(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2})")
CHANNEL_URL_RE = re.compile(r"'(https?://[^\s'<>]+)'")
CHANNEL_NAME_RE = re.compile(r'class="tip"[^>]*>([^<]+)<')

NEW_LABEL = "新上线"
ALIVE_LABEL = "存活"
DAYS_LABEL = "天"

CHALLENGE_URL_MARKERS = ("verify", "tonkiang")
CHALLENGE_BODY_LOWER_MARKERS = ("recaptcha", "not a robot", "cdn-cgi")
CHALLENGE_BODY_TEXT_MARKERS = ("请完成安全验证", "人机验证", "验证您是真人")

# Probe config
PROBE_WORKERS = int(os.getenv("PROBE_WORKERS", "4"))
PROBE_TIMEOUT = 5
PROBE_DELAY = 0.3

logger = logging.getLogger("scraper")


def setup_logger(log_file: str, append: bool = False) -> logging.Logger:
    os.makedirs(os.path.dirname(log_file), exist_ok=True)
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%H:%M:%S")

    fh = logging.FileHandler(log_file, encoding="utf-8", mode="a" if append else "w")
    fh.setLevel(logging.INFO)
    fh.setFormatter(fmt)

    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)

    logger.addHandler(fh)
    logger.addHandler(ch)
    return logger


def rand_page_delay() -> float:
    return random.uniform(MIN_DELAY_PAGE, MAX_DELAY_PAGE)


def atomic_write_json(path: str, data) -> None:
    dir_name = os.path.dirname(path) or "."
    os.makedirs(dir_name, exist_ok=True)
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=dir_name,
            prefix=".tmp_",
            suffix=".json",
            delete=False,
        ) as tmp:
            tmp_path = tmp.name
            json.dump(data, tmp, ensure_ascii=False, indent=2)
            tmp.flush()
            os.fsync(tmp.fileno())
        os.replace(tmp_path, path)
        tmp_path = None
    finally:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass


def load_json_safe(path: str, default):
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        logger.warning("Failed to load cache file %s: %s", path, e)
        return default


def parse_iso_datetime(value: str | None) -> datetime | None:
    if not value or not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def build_source_cache(sources_path: str, channels_path: str) -> tuple[dict, dict]:
    cached_sources_raw = load_json_safe(sources_path, [])
    cached_channels_raw = load_json_safe(channels_path, [])

    sources_by_ip: dict[str, dict] = {}
    if isinstance(cached_sources_raw, list):
        for s in cached_sources_raw:
            if isinstance(s, dict) and s.get("ip"):
                sources_by_ip[s["ip"]] = s

    channels_by_ip: dict[str, list[dict]] = {}
    if isinstance(cached_channels_raw, list):
        for ch in cached_channels_raw:
            if isinstance(ch, dict) and ch.get("ip"):
                channels_by_ip.setdefault(ch["ip"], []).append(ch)

    return sources_by_ip, channels_by_ip


def is_cache_fresh(
    src: dict,
    cached_src: dict | None,
    cached_channels: list[dict] | None,
    cache_days: int,
    now_utc: datetime,
) -> bool:
    if cache_days <= 0 or not cached_src or not cached_channels:
        return False

    cur_online = src.get("online_datetime")
    cur_count = src.get("channel_count", 0)
    if not cur_online or cur_count <= 0:
        return False

    if cached_src.get("online_datetime") != cur_online:
        return False
    if cached_src.get("channel_count") != cur_count:
        return False

    fetched_dt = parse_iso_datetime(cached_src.get("fetched_at"))
    if fetched_dt is None:
        return False

    age_secs = (now_utc - fetched_dt).total_seconds()
    return 0 <= age_secs < cache_days * 86400


def apply_source_metadata(channels: list[dict], src: dict) -> list[dict]:
    enriched = []
    for ch in channels:
        item = dict(ch)
        item["ip"] = src["ip"]
        item["operator"] = src.get("operator", "")
        item["location"] = src.get("location", "")
        item["online_date"] = src.get("online_date", "")
        item["survival_days"] = src.get("survival_days", 0)
        enriched.append(item)
    return enriched


def is_challenge_response(text: str, current_url: str = "") -> bool:
    url_lower = current_url.lower()
    if any(marker in url_lower for marker in CHALLENGE_URL_MARKERS):
        return True
    body_lower = text.lower()
    if any(marker in body_lower for marker in CHALLENGE_BODY_LOWER_MARKERS):
        return True
    if any(marker in text for marker in CHALLENGE_BODY_TEXT_MARKERS):
        return True
    return False


def create_context(browser):
    return browser.new_context(
        user_agent=BROWSER_UA,
        viewport={"width": 1920, "height": 1080},
        locale="zh-CN",
        timezone_id="Asia/Shanghai",
        reduced_motion="reduce",
    )


def fetch_multicast_sources(browser, url: str) -> str:
    """Fetch a single multicast list page using a shared Playwright browser."""
    for attempt in range(MAX_LIST_RETRIES):
        context = None
        try:
            context = create_context(browser)
            page = context.new_page()
            page.goto(url, wait_until="networkidle", timeout=PLAYWRIGHT_TIMEOUT)
            current_url = page.url
            body_text = page.content()

            if is_challenge_response(body_text, current_url):
                logger.warning("Verification/challenge page detected at %s; stopping list fetch", current_url)
                return ""

            if len(body_text) > 5000 and "result" in body_text:
                logger.info("Got valid list response (%d bytes)", len(body_text))
                return body_text

            logger.warning(
                "Unexpected list response (attempt %d/%d, len=%d)",
                attempt + 1,
                MAX_LIST_RETRIES,
                len(body_text),
            )
            if attempt < MAX_LIST_RETRIES - 1:
                time.sleep(10)
        except Exception as e:
            logger.warning("List fetch attempt %d/%d failed: %s", attempt + 1, MAX_LIST_RETRIES, e)
            if attempt < MAX_LIST_RETRIES - 1:
                time.sleep(12)
        finally:
            if context is not None:
                try:
                    context.close()
                except Exception:
                    pass

    logger.error("Failed to fetch list page after %d attempts: %s", MAX_LIST_RETRIES, url)
    return ""


def parse_multicast_sources(html_text: str) -> list[dict]:
    if not html_text:
        return []

    try:
        tree = lxml_html.fromstring(html_text)
    except Exception as e:
        logger.warning("Failed to parse source list HTML: %s", e)
        return []

    sources = []
    result_nodes = tree.xpath('//div[contains(concat(" ", normalize-space(@class), " "), " result ")]')
    for node in result_nodes:
        hrefs = node.xpath('.//a[contains(@href, "channellist.html?")]/@href')
        if not hrefs:
            continue

        qs = parse_qs(urlparse(hrefs[0]).query)
        ip = (qs.get("ip") or [""])[0].strip()
        if not ip:
            continue

        p_raw = (qs.get("p") or [""])[0].strip()
        start_page = int(p_raw) if p_raw.isdigit() and int(p_raw) > 0 else 1
        tk = (qs.get("tk") or [""])[0].strip()

        item: dict = {
            "ip": ip,
            "start_page": start_page,
            "tk": tk,
            "channel_count": 0,
        }

        # Exclude <b> tags inside the survival status block so channel_count is accurate
        count_texts = node.xpath(
            './/b[not(ancestor::*[contains(@style, "color:limegreen")])]/text()'
        )
        for ct in count_texts:
            ct = ct.strip()
            if ct.isdigit():
                item["channel_count"] = int(ct)
                break

        full_text = node.text_content()
        dt_match = DATETIME_RE.search(full_text)
        if dt_match:
            item["online_datetime"] = dt_match.group(1)
            item["online_date"] = dt_match.group(1).split()[0]

        sv_nodes = node.xpath('.//*[contains(@style, "color:limegreen")]')
        if sv_nodes:
            sv_text = sv_nodes[0].text_content()
            if NEW_LABEL in sv_text:
                item["survival_status"] = NEW_LABEL
                item["survival_days"] = 0
            else:
                sv_html = etree.tostring(sv_nodes[0], encoding="unicode")
                dm = INT_BOLD_RE.search(sv_html)
                if dm:
                    days = int(dm.group(1))
                    item["survival_days"] = days
                    item["survival_status"] = f"{ALIVE_LABEL}{days}{DAYS_LABEL}"

        info_text = " ".join(t.strip() for t in node.xpath(".//i//text()") if t.strip())
        if info_text:
            om = OP_RE.search(info_text)
            if om:
                item["operator"] = om.group(1)
            lm = LOC_RE.search(info_text)
            if lm:
                item["location"] = lm.group(1)

        sources.append(item)

    return sources


def filter_hotel_sources(sources: list[dict]) -> list[dict]:
    return [s for s in sources if s.get("survival_days", 0) > 0]


def fetch_all_multicast_sources(browser, max_pages: int = MAX_LIST_PAGES) -> list[dict]:
    all_sources: list[dict] = []
    seen_ips: set[str] = set()

    for page_num in range(1, max_pages + 1):
        if page_num == 1:
            url = f"{BASE_URL}/iptvmulticast.php"
        else:
            params = urlencode({"page": page_num, "iphone16": "", "code": ""})
            url = f"{BASE_URL}/iptvmulticast.php?{params}"

        logger.info("Fetching source list page %d/%d ...", page_num, max_pages)
        html_text = fetch_multicast_sources(browser, url)
        if not html_text:
            logger.warning("List page %d returned empty/stopped; stopping pagination", page_num)
            break

        sources = parse_multicast_sources(html_text)
        if not sources:
            logger.info("List page %d parsed 0 sources; stopping pagination", page_num)
            break

        new_count = 0
        for s in sources:
            if s["ip"] not in seen_ips:
                seen_ips.add(s["ip"])
                all_sources.append(s)
                new_count += 1

        logger.info("Page %d: %d parsed (%d new unique)", page_num, len(sources), new_count)
        if new_count == 0:
            logger.info("Page %d contained only duplicate sources; stopping pagination", page_num)
            break

        if page_num < max_pages:
            time.sleep(rand_page_delay())

    return all_sources


def parse_channels_response(text: str) -> list[dict]:
    """Extract (channel_name, stream_url) pairs safely without cross-row shifting."""
    paired: list[dict] = []

    try:
        root = lxml_html.fromstring(f"<div>{text}</div>")
        tip_nodes = root.xpath('.//*[contains(concat(" ", normalize-space(@class), " "), " tip ")]')
        for tip_node in tip_nodes:
            name = htmlmod.unescape(tip_node.text_content().strip())
            if not name:
                continue

            cur = tip_node
            matched_url = None
            while cur is not None and cur is not root:
                snippet = etree.tostring(cur, encoding="unicode")
                found_urls = CHANNEL_URL_RE.findall(snippet)
                if len(found_urls) == 1:
                    matched_url = htmlmod.unescape(found_urls[0].strip())
                    break
                if len(found_urls) > 1:
                    break
                cur = cur.getparent()

            if matched_url:
                paired.append({"channel_name": name, "stream_url": matched_url})

        if paired:
            if len(paired) != len(tip_nodes):
                logger.warning(
                    "DOM pairing kept %d/%d tip entries (skipped unmatched rows to avoid shift)",
                    len(paired),
                    len(tip_nodes),
                )
            return paired
    except Exception as e:
        logger.debug("DOM channel parse failed, falling back to regex: %s", e)

    # Fallback when response is a flat structure that cannot be paired by ancestor
    urls = [htmlmod.unescape(u.strip()) for u in CHANNEL_URL_RE.findall(text)]
    names = [htmlmod.unescape(n.strip()) for n in CHANNEL_NAME_RE.findall(text) if n.strip()]
    if len(urls) != len(names):
        logger.warning(
            "Fallback regex count mismatch: %d names vs %d urls; pairing min length",
            len(names),
            len(urls),
        )
    pair_len = min(len(urls), len(names))
    return [
        {"channel_name": names[i], "stream_url": urls[i]}
        for i in range(pair_len)
        if names[i] or urls[i]
    ]


def fetch_channels_playwright(
    browser,
    ip: str,
    tk: str,
    start_page: int = 1,
    expected_count: int = 0,
    max_pages: int = MAX_PAGES_PER_SOURCE,
    deadline: float | None = None,
) -> tuple[list[dict], bool]:
    """Fetch channels for one source. Returns (channels, stopped_by_challenge)."""
    channels: list[dict] = []
    seen_urls: set[str] = set()
    page_count = 0
    consecutive_empty = 0
    stopped_by_challenge = False
    session_start = time.time()

    context = None
    try:
        context = create_context(browser)
        page = context.new_page()
        last_page = start_page + max_pages - 1

        for p in range(start_page, last_page + 1):
            now = time.time()
            if now - session_start > MAX_SESSION_SECS:
                logger.warning("      Session limit (%ds) reached after %d pages", MAX_SESSION_SECS, page_count)
                break
            if deadline is not None and now >= deadline:
                logger.warning("      Global runtime budget reached; stopping source early")
                break

            query = urlencode({"ip": ip, "tk": tk, "p": p})
            url = f"{BASE_URL}/channellist.html?{query}"

            try:
                with page.expect_response(
                    lambda resp: "getall.php" in resp.url,
                    timeout=PLAYWRIGHT_TIMEOUT,
                ) as response_info:
                    page.goto(url, wait_until="domcontentloaded", timeout=PLAYWRIGHT_TIMEOUT)
                response = response_info.value
                status = response.status
                text = response.text()
            except Exception as e:
                logger.warning("      p=%d: response error (%s), stopping source", p, e)
                break

            if is_challenge_response(text, page.url):
                logger.warning("      p=%d: verification/challenge detected (%d bytes), stopping", p, len(text))
                stopped_by_challenge = True
                break

            if status not in (200, 201):
                logger.warning("      p=%d: HTTP %d (%d bytes), stopping source", p, status, len(text))
                break

            items = parse_channels_response(text)
            if items:
                consecutive_empty = 0
                new_items = 0
                for item in items:
                    stream_url = item.get("stream_url", "")
                    if stream_url and stream_url in seen_urls:
                        continue
                    if stream_url:
                        seen_urls.add(stream_url)
                    channels.append(item)
                    new_items += 1
                page_count += 1
                logger.info(
                    "      p=%d: got %d channels (%d new, total=%d/%s)",
                    p,
                    len(items),
                    new_items,
                    len(channels),
                    expected_count if expected_count > 0 else "?",
                )
                if new_items == 0:
                    logger.info("      p=%d: no new unique channels, stopping source", p)
                    break
                if expected_count > 0 and len(channels) >= expected_count:
                    logger.info("      Reached expected channel_count (%d), stopping early", expected_count)
                    break
            else:
                consecutive_empty += 1
                if p == start_page == 1 and consecutive_empty == 1:
                    logger.info("      p=%d: empty initial page, trying next page once", p)
                else:
                    logger.info("      p=%d: empty (%d, %d bytes), stopping source", p, status, len(text))
                    break

            if p < last_page:
                pdelay = rand_page_delay()
                if page_count > 0 and page_count % EXTRA_DELAY_EVERY_N_PAGES == 0:
                    extra = random.uniform(MIN_EXTRA_DELAY, MAX_EXTRA_DELAY)
                    logger.info(
                        "      -- extra pause %.0fs (every %d pages) --",
                        extra,
                        EXTRA_DELAY_EVERY_N_PAGES,
                    )
                    pdelay += extra
                if deadline is not None:
                    remaining = deadline - time.time()
                    if remaining <= 0:
                        logger.warning("      Global runtime budget reached before delay")
                        break
                    pdelay = min(pdelay, remaining)
                time.sleep(pdelay)
    finally:
        if context is not None:
            try:
                context.close()
            except Exception:
                pass

    return channels, stopped_by_challenge


def probe_url(url: str, timeout: int = PROBE_TIMEOUT) -> str:
    """Check if an HTTP(S) stream URL responds. Returns 'alive' or 'dead'."""
    if not url or not url.startswith(("http://", "https://")):
        return "dead"

    try:
        req = urllib.request.Request(url, method="GET")
        req.add_header("User-Agent", BROWSER_UA)
        req.add_header("Range", "bytes=0-511")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status < 400:
                _ = resp.read(512)
                return "alive"
            return "dead"
    except (urllib.error.HTTPError, urllib.error.URLError, OSError, ValueError):
        return "dead"


def probe_channels(channels: list[dict]) -> list[dict]:
    """Probe unique channel URLs with per-host rate limiting."""
    total = len(channels)
    if total == 0:
        return []

    unique_urls = list(dict.fromkeys(ch.get("stream_url", "") for ch in channels))
    logger.info(
        "Probing %d unique URLs (from %d channels, workers=%d)...",
        len(unique_urls),
        total,
        PROBE_WORKERS,
    )

    host_locks_guard = threading.Lock()
    host_last_ts: dict[str, float] = {}

    def _probe_one(url: str) -> tuple[str, str]:
        if url.startswith(("http://", "https://")):
            host = urlparse(url).netloc
            if host and PROBE_DELAY > 0:
                with host_locks_guard:
                    last = host_last_ts.get(host, 0.0)
                    now = time.monotonic()
                    wait = max(0.0, last + PROBE_DELAY - now)
                    host_last_ts[host] = now + wait
                if wait > 0:
                    time.sleep(wait)
        return url, probe_url(url, timeout=PROBE_TIMEOUT)

    status_by_url: dict[str, str] = {}
    done_count = 0
    alive_unique = 0

    with ThreadPoolExecutor(max_workers=PROBE_WORKERS) as executor:
        futures = {executor.submit(_probe_one, u): u for u in unique_urls}
        for future in as_completed(futures):
            url = futures[future]
            try:
                _, status = future.result()
            except Exception as e:
                logger.warning("Probe error for %s: %s", url, e)
                status = "dead"
            status_by_url[url] = status
            done_count += 1
            if status == "alive":
                alive_unique += 1
            if done_count % 50 == 0 or done_count == len(unique_urls):
                logger.info(
                    "  %d/%d unique done (%d alive, %d dead)",
                    done_count,
                    len(unique_urls),
                    alive_unique,
                    done_count - alive_unique,
                )

    ordered: list[dict] = []
    alive_total = 0
    for ch in channels:
        item = dict(ch)
        status = status_by_url.get(item.get("stream_url", ""), "dead")
        item["alive"] = status
        if status == "alive":
            alive_total += 1
        ordered.append(item)

    logger.info("Probe done: %d alive, %d dead out of %d", alive_total, total - alive_total, total)
    return ordered


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="IPTV multicast hotel source scraper")
    parser.add_argument("--skip-probe", action="store_true", help="Skip HTTP stream probing")
    parser.add_argument(
        "--max-list-pages",
        type=int,
        default=MAX_LIST_PAGES,
        help=f"Max list pages to scan (default: {MAX_LIST_PAGES})",
    )
    parser.add_argument(
        "--max-pages-per-source",
        type=int,
        default=MAX_PAGES_PER_SOURCE,
        help=f"Max channel pages per source (default: {MAX_PAGES_PER_SOURCE})",
    )
    parser.add_argument(
        "--cache-days",
        type=int,
        default=CACHE_REFRESH_DAYS,
        help=f"Reuse unchanged source channels within N days (default: {CACHE_REFRESH_DAYS})",
    )
    parser.add_argument("--no-cache", action="store_true", help="Disable incremental source caching")
    parser.add_argument(
        "--max-total-secs",
        type=int,
        default=MAX_TOTAL_SECS,
        help=f"Global runtime budget in seconds (default: {MAX_TOTAL_SECS})",
    )
    parser.add_argument("--append-log", action="store_true", help="Append to scraper.log instead of overwriting")
    return parser.parse_args()


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    args = parse_args()
    cache_days = 0 if args.no_cache else max(0, args.cache_days)
    deadline = time.time() + args.max_total_secs if args.max_total_secs > 0 else None

    setup_logger(LOG_FILE, append=args.append_log)
    now_utc = datetime.now(timezone.utc)
    logger.info("=" * 60)
    logger.info(
        "IPTV Hotel Source Scraper - %s (list_pages=%d, src_pages=%d, cache_days=%d, budget=%ds)",
        now_utc.strftime("%Y-%m-%d %H:%M:%S UTC"),
        args.max_list_pages,
        args.max_pages_per_source,
        cache_days,
        args.max_total_secs,
    )
    logger.info("=" * 60)

    cached_sources_by_ip, cached_channels_by_ip = build_source_cache(OUTPUT_SOURCES, OUTPUT_CHANNELS)
    if cached_sources_by_ip:
        logger.info("Loaded cache: %d sources, %d with saved channels", len(cached_sources_by_ip), len(cached_channels_by_ip))

    all_results: list[dict] = []
    hotel_sources: list[dict] = []

    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        try:
            logger.info("[1/3] Fetching multicast source list (up to %d pages)...", args.max_list_pages)
            time.sleep(DELAY_INIT)
            all_sources = fetch_all_multicast_sources(browser, max_pages=args.max_list_pages)
            logger.info("Total unique sources found: %d", len(all_sources))

            hotel_sources = filter_hotel_sources(all_sources)
            logger.info("Hotel sources (survival_days > 0): %d", len(hotel_sources))
            if not hotel_sources:
                logger.warning("No hotel sources found; keeping existing output files untouched.")
                return

            for s in hotel_sources:
                logger.info(
                    "  %s | %dch | %s | %s | %s",
                    s["ip"],
                    s.get("channel_count", 0),
                    s.get("operator", ""),
                    s.get("location", ""),
                    s.get("survival_status", ""),
                )

            logger.info(
                "[2/3] Fetching channel lists (max %d pages/source, %.0f-%.0fs delay)...",
                args.max_pages_per_source,
                MIN_DELAY_PAGE,
                MAX_DELAY_PAGE,
            )

            cache_hits = 0
            fetched_sources = 0
            challenge_stopped = False
            did_live_fetch = False

            def _save_merged_checkpoint(processed_count: int) -> None:
                merged = list(all_results)
                merged_sources = list(hotel_sources[:processed_count])
                seen_ips = {s["ip"] for s in merged_sources}
                for pending_src in hotel_sources[processed_count:]:
                    pip = pending_src["ip"]
                    pending_copy = dict(pending_src)
                    csrc = cached_sources_by_ip.get(pip)
                    if csrc and csrc.get("fetched_at"):
                        pending_copy["fetched_at"] = csrc["fetched_at"]
                    merged_sources.append(pending_copy)
                    if pip in seen_ips:
                        continue
                    pcache = cached_channels_by_ip.get(pip)
                    if pcache:
                        merged.extend(apply_source_metadata(pcache, pending_copy))
                if merged:
                    atomic_write_json(OUTPUT_CHANNELS, merged)
                    atomic_write_json(OUTPUT_SOURCES, merged_sources)

            for i, src in enumerate(hotel_sources):
                ip = src["ip"]
                cached_src = cached_sources_by_ip.get(ip)
                cached_chs = cached_channels_by_ip.get(ip)

                if is_cache_fresh(src, cached_src, cached_chs, cache_days, now_utc):
                    src["fetched_at"] = cached_src["fetched_at"]
                    reused = apply_source_metadata(cached_chs, src)
                    all_results.extend(reused)
                    cache_hits += 1
                    logger.info(
                        "[%d/%d] %s -> cache hit (%d channels, fetched_at=%s)",
                        i + 1,
                        len(hotel_sources),
                        ip,
                        len(reused),
                        src["fetched_at"],
                    )
                    continue

                if challenge_stopped or (deadline is not None and time.time() >= deadline):
                    if cached_chs:
                        if cached_src and cached_src.get("fetched_at"):
                            src["fetched_at"] = cached_src["fetched_at"]
                        fallback = apply_source_metadata(cached_chs, src)
                        all_results.extend(fallback)
                        logger.info(
                            "[%d/%d] %s -> skipped (limit/challenge), kept %d cached channels",
                            i + 1,
                            len(hotel_sources),
                            ip,
                            len(fallback),
                        )
                    else:
                        logger.warning("[%d/%d] %s -> skipped (limit/challenge)", i + 1, len(hotel_sources), ip)
                    continue

                if not src.get("tk"):
                    logger.warning("[%d/%d] %s -> missing tk token, skipping", i + 1, len(hotel_sources), ip)
                    if cached_chs:
                        if cached_src and cached_src.get("fetched_at"):
                            src["fetched_at"] = cached_src["fetched_at"]
                        all_results.extend(apply_source_metadata(cached_chs, src))
                    continue

                # Only sleep between two actual live fetches (skip before first fetch and around cache hits)
                if did_live_fetch:
                    rd = random.uniform(MIN_DELAY_SOURCE, MAX_DELAY_SOURCE)
                    if deadline is not None:
                        remaining = deadline - time.time()
                        if remaining <= 0:
                            if cached_chs:
                                if cached_src and cached_src.get("fetched_at"):
                                    src["fetched_at"] = cached_src["fetched_at"]
                                all_results.extend(apply_source_metadata(cached_chs, src))
                            logger.warning("[%d/%d] %s -> skipped (global budget reached)", i + 1, len(hotel_sources), ip)
                            continue
                        rd = min(rd, remaining)
                    logger.info("      -> waiting %.1fs before next live source...", rd)
                    time.sleep(rd)

                logger.info(
                    "[%d/%d] %s (expected=%d, %s)...",
                    i + 1,
                    len(hotel_sources),
                    ip,
                    src.get("channel_count", 0),
                    src.get("survival_status", ""),
                )
                channels, hit_challenge = fetch_channels_playwright(
                    browser,
                    ip=ip,
                    tk=src["tk"],
                    start_page=src.get("start_page", 1),
                    expected_count=src.get("channel_count", 0),
                    max_pages=args.max_pages_per_source,
                    deadline=deadline,
                )
                did_live_fetch = True

                if hit_challenge:
                    challenge_stopped = True

                if channels:
                    src["fetched_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
                    enriched = apply_source_metadata(channels, src)
                    all_results.extend(enriched)
                    fetched_sources += 1
                    logger.info("      -> %d channels fetched", len(enriched))
                    # Merged checkpoint preserves pending cached sources if killed mid-run
                    _save_merged_checkpoint(i + 1)
                elif cached_chs:
                    if cached_src and cached_src.get("fetched_at"):
                        src["fetched_at"] = cached_src["fetched_at"]
                    fallback = apply_source_metadata(cached_chs, src)
                    all_results.extend(fallback)
                    logger.warning("      -> 0 channels fetched; kept %d cached channels", len(fallback))
                else:
                    logger.warning("      -> 0 channels fetched")

            logger.info(
                "Summary: %d sources (%d fetched live, %d cache hits), %d total channels",
                len(hotel_sources),
                fetched_sources,
                cache_hits,
                len(all_results),
            )
        finally:
            try:
                browser.close()
            except Exception:
                pass

    atomic_write_json(OUTPUT_SOURCES, hotel_sources)
    logger.info("Saved sources to %s", OUTPUT_SOURCES)

    if not all_results:
        logger.error("No channels available; refusing to overwrite %s", OUTPUT_CHANNELS)
        raise RuntimeError("No channels fetched")

    atomic_write_json(OUTPUT_CHANNELS, all_results)
    logger.info("Saved %d channels to %s", len(all_results), OUTPUT_CHANNELS)

    if args.skip_probe:
        logger.info("[3/3] Skipping probe (--skip-probe)")
        alive_results = all_results
    else:
        logger.info("[3/3] Probing channel URLs...")
        alive_results = probe_channels(all_results)
        atomic_write_json(OUTPUT_ALIVE, alive_results)
        alive_count = sum(1 for c in alive_results if c.get("alive") == "alive")
        logger.info(
            "Saved to %s (%d alive, %d dead)",
            OUTPUT_ALIVE,
            alive_count,
            len(alive_results) - alive_count,
        )

    logger.info("Preview (first 5 channels):")
    for c in alive_results[:5]:
        status = c.get("alive", "?")
        logger.info("  [%s] %s: %s", status, c.get("channel_name", "N/A"), c.get("stream_url", "N/A"))
    logger.info("Done.")


if __name__ == "__main__":
    main()
