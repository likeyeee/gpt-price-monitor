#!/usr/bin/env python3
"""Low-frequency shop discovery seeded by the plus123 product catalog."""
import fcntl
import gzip
import html
import json
import os
import random
import re
import signal
import ssl
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote_plus, unquote
from urllib.request import Request, urlopen

from history_sources import discover_history_urls
from cache_backend import bump_data_version, distributed_lock
from storage import DB_ERRORS, connect as db_connect, is_mysql, table_columns

# Import keyword generator and search engines
try:
    from keyword_generator import get_next_keywords, generate_search_queries
    KEYWORD_GENERATOR_AVAILABLE = True
except ImportError:
    KEYWORD_GENERATOR_AVAILABLE = False

try:
    from search_engines import SEARCH_ENGINES, run_search, get_available_engines
    SEARCH_ENGINES_AVAILABLE = True
except ImportError:
    SEARCH_ENGINES_AVAILABLE = False


BASE = "https://pay.ldxp.cn"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
SEED_TOKEN = "plus123"
KNOWN_TOKENS_FILE = os.path.expanduser("~/.hermes/known_shop_tokens.json")
SEED_PRODUCTS_FILE = os.path.expanduser("~/.hermes/plus123_products.json")
SEED_STATE_FILE = os.path.expanduser("~/.hermes/plus123_keyword_state.json")
HISTORY_STATE_FILE = os.path.expanduser("~/.hermes/history_discovery_state.json")
PLATFORM_COOLDOWN_FILE = os.environ.get(
    "GPT_PLATFORM_COOLDOWN_FILE",
    os.path.expanduser("~/.cache/gpt-price-monitor-platform-cooldown"),
)
PLATFORM_RATE_FILE = os.environ.get(
    "GPT_PLATFORM_RATE_FILE", "/tmp/gpt-price-monitor-platform-rate.lock"
)
PLATFORM_COOLDOWN_SECONDS = 900
SEARCH_GAP = 2.0
SEARCH_TIMEOUT = 8
EXTERNAL_SEARCH_TIMEOUT = 5
SEARCH_QUERY_BUDGET = max(4, int(os.environ.get("GPT_DISCOVERY_QUERY_BUDGET", "16")))
SEARCH_SOURCES_PER_RUN = max(1, min(4, int(os.environ.get("GPT_DISCOVERY_SOURCES_PER_RUN", "1"))))
COMMONCRAWL_BATCH = max(1, int(os.environ.get("GPT_COMMONCRAWL_BATCH", "2")))
PAGE_SIZE = 1000
MAX_NEW_SHOPS_PER_RUN = 40
MAX_ITEM_LOOKUPS = 40
BING_PAGES = 1
REQUEST_GAP = 2.0
GOODS_TYPES = ("card", "article", "resource", "equity")
RELEVANT_NAME_TERMS = (
    "gpt", "chatgpt", "openai", "codex", "k12", "plus", "pro", "team",
    "账号", "成品", "代充", "直充", "订阅", "会员", "额度", "共享", "独享",
)
BOUNDARY_NAME_TERMS = {"pro", "team"}


class DiscoveryInterrupted(RuntimeError):
    pass


def request_shutdown(signum, _frame):
    raise DiscoveryInterrupted(
        "discovery interrupted by signal {}; partial results saved".format(signum)
    )

BASE_QUERIES = (
    '"pay.ldxp.cn/shop/"',
    'inurl:pay.ldxp.cn/shop',
    '"pay.ldxp.cn/item/"',
    'site:pay.ldxp.cn/shop GPT',
    'site:pay.ldxp.cn/shop ChatGPT Plus',
    'site:pay.ldxp.cn/shop "GPT Team"',
    'site:pay.ldxp.cn/shop K12 GPT',
    'site:pay.ldxp.cn/shop GPT 成品号',
    'site:pay.ldxp.cn/shop GPT 代充',
    'site:pay.ldxp.cn/shop OpenAI',
    'site:pay.ldxp.cn/shop Codex',
    'site:pay.ldxp.cn/item GPT',
    'site:pay.ldxp.cn/item ChatGPT',
)


def read_response(response):
    raw = response.read()
    if response.headers.get("Content-Encoding", "").lower() == "gzip" or raw.startswith(b"\x1f\x8b"):
        raw = gzip.decompress(raw)
    return raw


def has_relevant_name_term(value):
    text = (value or "").lower()
    for term in RELEVANT_NAME_TERMS:
        if term in BOUNDARY_NAME_TERMS:
            if re.search(r"(?<![a-z0-9]){}(?![a-z0-9])".format(re.escape(term)), text):
                return True
        elif term in text:
            return True
    return False


def request_json(path, payload, token):
    from request_utils import get_random_headers, fetch_with_retry
    headers = get_random_headers()
    headers["Accept"] = "application/json"
    headers["Content-Type"] = "application/json"
    headers["Referer"] = BASE + "/shop/" + token
    context = ssl.create_default_context()
    for attempt in range(2):
        remaining = platform_cooldown_remaining()
        if remaining > 0:
            raise PlatformCooldown("upstream cooldown {:.0f}s remaining".format(remaining))
        REQUEST_GATE.wait()
        remaining = platform_cooldown_remaining()
        if remaining > 0:
            raise PlatformCooldown("upstream cooldown {:.0f}s remaining".format(remaining))
        try:
            raw, response = fetch_with_retry(BASE + path, data=payload, headers=headers, token=token, timeout=20, max_retries=1)
            if raw is None:
                raise RuntimeError("fetch returned empty response")
            content_type = response.headers.get("Content-Type", "").lower()
            if "json" not in content_type and raw.lstrip().lower().startswith((b"<html", b"<!doctype")):
                mark_platform_blocked()
                raise PlatformCooldown(
                    "upstream returned an anti-bot verification page; cooling down for {}s".format(
                        PLATFORM_COOLDOWN_SECONDS
                    )
                )
            return json.loads(raw.decode("utf-8"))
        except PlatformCooldown:
            raise
        except HTTPError as exc:
            if exc.code in (403, 429):
                mark_platform_blocked()
                raise PlatformCooldown(
                    "upstream returned HTTP {}; cooling down for {}s".format(
                        exc.code, PLATFORM_COOLDOWN_SECONDS
                    )
                )
            if attempt:
                raise
        except Exception:
            if attempt:
                raise
        time.sleep(random.uniform(1.0, 2.0))


class RequestGate:
    """Keep all calls to the merchant platform spaced out across this run."""
    def __init__(self, gap):
        self.gap = gap
        self.lock = threading.Lock()
        self.next_at = 0.0

    def wait(self):
        with self.lock:
            Path(PLATFORM_RATE_FILE).touch(exist_ok=True)
            with open(PLATFORM_RATE_FILE, "r+") as handle:
                fcntl.flock(handle, fcntl.LOCK_EX)
                try:
                    raw = handle.read().strip()
                    last_started = float(raw) if raw else 0.0
                    delay = max(0.0, last_started + self.gap - time.time())
                    if delay:
                        time.sleep(delay)
                    handle.seek(0)
                    handle.truncate()
                    handle.write(str(time.time()))
                    handle.flush()
                finally:
                    fcntl.flock(handle, fcntl.LOCK_UN)


class PlatformCooldown(RuntimeError):
    pass


def mark_platform_blocked():
    until = time.time() + PLATFORM_COOLDOWN_SECONDS
    try:
        path = Path(PLATFORM_COOLDOWN_FILE)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(str(until), encoding="ascii")
    except OSError:
        pass


def platform_cooldown_remaining():
    try:
        until = float(
            Path(PLATFORM_COOLDOWN_FILE).read_text(encoding="ascii").strip()
        )
    except (OSError, ValueError):
        return 0.0
    return max(0.0, until - time.time())


REQUEST_GATE = RequestGate(REQUEST_GAP)


def load_known_tokens():
    known = set()
    if os.path.exists(KNOWN_TOKENS_FILE):
        try:
            with open(KNOWN_TOKENS_FILE, encoding="utf-8") as handle:
                known.update(json.load(handle))
        except Exception:
            pass
    try:
        with db_connect() as conn:
            known.update(row[0] for row in conn.execute("SELECT token FROM shops"))
    except DB_ERRORS:
        pass
    known.add(SEED_TOKEN)
    return known


def save_known_tokens(tokens):
    directory = os.path.dirname(KNOWN_TOKENS_FILE)
    if directory and not os.path.isdir(directory):
        os.makedirs(directory)
    with open(KNOWN_TOKENS_FILE, "w", encoding="utf-8") as handle:
        json.dump(sorted(tokens), handle, ensure_ascii=False)


def load_recursive_product_names(seed_names):
    """Mix the bootstrap catalog with names found in every known shop."""
    names = list(seed_names)
    seen = set(names)
    try:
        with db_connect() as conn:
            rows = conn.execute("""
                SELECT name FROM discovery_keywords ORDER BY last_seen DESC LIMIT 5000
            """).fetchall()
            rows += conn.execute(
                "SELECT name FROM goods WHERE name IS NOT NULL ORDER BY last_seen DESC LIMIT 3000"
            ).fetchall()
        for (name,) in rows:
            name = clean_name(name)
            if name and name not in seen:
                names.append(name)
                seen.add(name)
    except DB_ERRORS:
        pass
    return names


def ensure_candidate_schema():
    with db_connect(timeout=20) as conn:
        if is_mysql():
            required = {
                "discovery_candidates",
                "discovery_item_links",
                "discovery_runs",
                "discovery_keywords",
            }
            found = {
                row[0]
                for row in conn.execute(
                    "SELECT TABLE_NAME FROM information_schema.TABLES "
                    "WHERE TABLE_SCHEMA=DATABASE()"
                ).fetchall()
            }
            if not required.issubset(found):
                raise RuntimeError("MySQL schema is incomplete; run mysql_schema.sql")
            return
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS discovery_candidates (
                token TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                keyword TEXT,
                first_seen INTEGER NOT NULL,
                last_seen INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'pending',
                last_error TEXT
            );
            CREATE TABLE IF NOT EXISTS discovery_item_links (
                goods_key TEXT PRIMARY KEY,
                source_shop TEXT,
                source_goods_key TEXT,
                first_seen INTEGER NOT NULL,
                last_seen INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'pending',
                owner_token TEXT,
                last_error TEXT
            );
            CREATE TABLE IF NOT EXISTS discovery_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at INTEGER NOT NULL,
                finished_at INTEGER,
                status TEXT NOT NULL,
                recursive_names INTEGER DEFAULT 0,
                queries_run INTEGER DEFAULT 0,
                item_links INTEGER DEFAULT 0,
                candidates_found INTEGER DEFAULT 0,
                shops_verified INTEGER DEFAULT 0,
                known_shops INTEGER DEFAULT 0,
                error_count INTEGER DEFAULT 0,
                message TEXT
            );
            CREATE TABLE IF NOT EXISTS discovery_keywords (
                name TEXT PRIMARY KEY,
                source_shop TEXT,
                goods_type TEXT,
                first_seen INTEGER NOT NULL,
                last_seen INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_discovery_keywords_seen
                ON discovery_keywords(last_seen DESC);
        """)


def record_discovery_keywords(products, source_shop, goods_type):
    rows = []
    now = int(time.time())
    for product in products:
        name = clean_name(product.get("name", ""))
        if name:
            rows.append((name, source_shop, goods_type, now, now))
    if not rows:
        return
    ensure_candidate_schema()
    with db_connect(timeout=20) as conn:
        conn.executemany("""
            INSERT INTO discovery_keywords(name,source_shop,goods_type,first_seen,last_seen)
            VALUES(?,?,?,?,?)
            ON CONFLICT(name) DO UPDATE SET source_shop=excluded.source_shop,
            goods_type=excluded.goods_type,last_seen=excluded.last_seen
        """, rows)


def load_pending_item_links(limit=MAX_ITEM_LOOKUPS):
    try:
        with db_connect() as conn:
            return [row[0] for row in conn.execute(
                "SELECT goods_key FROM discovery_item_links "
                "WHERE status IN ('pending','retry') AND attempts < 5 "
                "ORDER BY first_seen LIMIT ?", (limit,)
            )]
    except DB_ERRORS:
        return []


def update_item_link(goods_key, status, owner_token="", error=""):
    ensure_candidate_schema()
    now = int(time.time())
    with db_connect(timeout=20) as conn:
        conn.execute("""
            INSERT INTO discovery_item_links(goods_key,first_seen,last_seen,status,owner_token,last_error,attempts)
            VALUES(?,?,?, ?,?,?,1)
            ON CONFLICT(goods_key) DO UPDATE SET status=excluded.status,
            owner_token=excluded.owner_token,last_error=excluded.last_error,
            last_seen=excluded.last_seen,attempts=discovery_item_links.attempts+1
        """, (goods_key, now, now, status, owner_token, error[:300]))


def record_item_links(goods_keys, source_shop="", source_goods_key=""):
    if not goods_keys:
        return
    ensure_candidate_schema()
    now = int(time.time())
    with db_connect(timeout=20) as conn:
        for goods_key in set(goods_keys):
            conn.execute("""
                INSERT INTO discovery_item_links(
                    goods_key,source_shop,source_goods_key,first_seen,last_seen,status
                ) VALUES(?,?,?,?,?,'pending')
                ON CONFLICT(goods_key) DO UPDATE SET
                    last_seen=excluded.last_seen,
                    source_shop=CASE WHEN excluded.source_shop<>'' THEN excluded.source_shop
                                     ELSE discovery_item_links.source_shop END,
                    source_goods_key=CASE WHEN excluded.source_goods_key<>'' THEN excluded.source_goods_key
                                          ELSE discovery_item_links.source_goods_key END,
                    status=CASE WHEN discovery_item_links.status='resolved' THEN 'resolved'
                                ELSE discovery_item_links.status END
            """, (goods_key, source_shop, source_goods_key, now, now))


def load_pending_candidates():
    try:
        with db_connect() as conn:
            return {
                row[0]: {"source": row[1], "keyword": row[2] or ""}
                for row in conn.execute(
                    "SELECT token,source,keyword FROM discovery_candidates "
                    "WHERE status IN ('pending','retry') AND attempts < 5"
                )
            }
    except DB_ERRORS:
        return {}


def record_candidates(candidates):
    if not candidates:
        return
    ensure_candidate_schema()
    now = int(time.time())
    with db_connect(timeout=20) as conn:
        for token, meta in candidates.items():
            conn.execute("""
                INSERT INTO discovery_candidates(token,source,keyword,first_seen,last_seen,status)
                VALUES(?,?,?,?,?,'pending')
                ON CONFLICT(token) DO UPDATE SET last_seen=excluded.last_seen,
                source=excluded.source,keyword=excluded.keyword,
                status=CASE WHEN discovery_candidates.status='verified' THEN 'verified' ELSE 'pending' END
            """, (token, meta.get("source", "unknown"), meta.get("keyword", ""), now, now))


def update_candidate(token, status, error=""):
    ensure_candidate_schema()
    with db_connect(timeout=20) as conn:
        conn.execute("""
            UPDATE discovery_candidates SET status=?, attempts=attempts+1,
            last_seen=?, last_error=? WHERE token=?
        """, (status, int(time.time()), error[:300], token))


def clean_name(value):
    value = html.unescape(re.sub(r"<[^>]+>", " ", value or ""))
    return re.sub(r"\s+", " ", value).strip()


def fetch_goods_pages(token, goods_type):
    """Read a public shop catalog with bounded paging."""
    products = []
    page = 1
    total = None
    while page <= 50 and (total is None or len(products) < total):
        payload = request_json("/shopApi/Shop/goodsList", {
            "token": token, "keywords": "", "category_id": "", "goods_type": goods_type,
            "page": page, "pageSize": PAGE_SIZE,
        }, token)
        if payload.get("code") != 1:
            break
        data = payload.get("data") or {}
        rows = data.get("list") or []
        total = int(data.get("total") or len(rows))
        if not rows:
            break
        products.extend(rows)
        page += 1
    return products


def extract_catalog_links(products, source_shop):
    candidates = {}
    item_keys = []
    known = load_known_tokens()
    for product in products:
        text = unquote(html.unescape(" ".join((
            product.get("name") or "", product.get("description") or "",
            product.get("link") or "", product.get("related") or "",
        ))))
        for token in re.findall(r"(?:https?:)?//pay\.ldxp\.cn/shop/([A-Za-z0-9._-]+)", text, re.I):
            if token and token != source_shop and token not in known:
                candidates[token] = {"source": "catalog-association", "keyword": product.get("name", "")}
        for goods_key in re.findall(r"(?:https?:)?//pay\.ldxp\.cn/item/([A-Za-z0-9_-]+)", text, re.I):
            if goods_key and goods_key != product.get("goods_key"):
                item_keys.append(goods_key)
    record_candidates(candidates)
    record_item_links(item_keys, source_shop=source_shop)
    return candidates, item_keys


def fetch_seed_names():
    if platform_cooldown_remaining() > 0 and os.path.exists(SEED_PRODUCTS_FILE):
        try:
            with open(SEED_PRODUCTS_FILE, encoding="utf-8") as handle:
                return json.load(handle).get("names", [])
        except Exception:
            pass
    names = []
    seen = set()
    type_counts = {}
    errors = []
    for goods_type in GOODS_TYPES:
        try:
            products = fetch_goods_pages(SEED_TOKEN, goods_type)
            type_counts[goods_type] = len(products)
            record_discovery_keywords(products, SEED_TOKEN, goods_type)
            extract_catalog_links(products, SEED_TOKEN)
            for product in products:
                name = clean_name(product.get("name", ""))
                if name and name not in seen:
                    names.append(name)
                    seen.add(name)
        except Exception as exc:
            errors.append("{}: {}".format(goods_type, exc))
    if names:
        directory = os.path.dirname(SEED_PRODUCTS_FILE)
        if directory and not os.path.isdir(directory):
            os.makedirs(directory)
        with open(SEED_PRODUCTS_FILE, "w", encoding="utf-8") as handle:
            json.dump({"updated_at": int(time.time()), "total": len(names),
                       "type_counts": type_counts, "names": names}, handle,
                      ensure_ascii=False, indent=2)
        if errors:
            print("seed catalog partial: {}".format("; ".join(errors)), file=sys.stderr)
        return names
    print("seed catalog unavailable: {}".format("; ".join(errors) or "empty"), file=sys.stderr)
    if os.path.exists(SEED_PRODUCTS_FILE):
        try:
            with open(SEED_PRODUCTS_FILE, encoding="utf-8") as handle:
                return json.load(handle).get("names", [])
        except Exception:
            pass
    return []


def load_seed_state():
    state = {"relevant_cursor": 0, "general_cursor": 0,
             "base_cursor": 0, "source_cursor": 0}
    try:
        with open(SEED_STATE_FILE, encoding="utf-8") as handle:
            loaded = json.load(handle)
            if isinstance(loaded, dict):
                state.update(loaded)
    except (OSError, ValueError):
        pass
    return state


def save_seed_state(state):
    path = Path(SEED_STATE_FILE)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")
    os.replace(str(temporary), str(path))


def next_seed_queries(names, limit=40):
    names = [name for name in names if len(name) >= 4]
    if not names:
        return []
    state = load_seed_state()
    relevant = [name for name in names if has_relevant_name_term(name)]
    relevant_set = set(relevant)
    general = [name for name in names if name not in relevant_set]
    # Keep GPT-related names dominant while still walking every catalog name.
    relevant_limit = min(max(1, (limit * 3) // 4), limit, len(relevant))
    general_limit = max(0, limit - relevant_limit)
    selected = []
    for pool, key, pool_limit in (
        (relevant, "relevant_cursor", relevant_limit),
        (general, "general_cursor", general_limit),
    ):
        if not pool or pool_limit <= 0:
            continue
        cursor = int(state.get(key, 0)) % len(pool)
        count = min(pool_limit, len(pool))
        selected.extend(pool[(cursor + i) % len(pool)] for i in range(count))
        state[key] = (cursor + count) % len(pool)
    save_seed_state(state)
    return ['site:pay.ldxp.cn "{}"'.format(name[:90]) for name in selected]


def next_base_queries(limit):
    state = load_seed_state()
    count = min(max(0, limit), len(BASE_QUERIES))
    if not count:
        return []
    cursor = int(state.get("base_cursor", 0)) % len(BASE_QUERIES)
    selected = [BASE_QUERIES[(cursor + index) % len(BASE_QUERIES)] for index in range(count)]
    state["base_cursor"] = (cursor + count) % len(BASE_QUERIES)
    save_seed_state(state)
    return selected


def next_search_sources(limit):
    # Use available search engines
    if SEARCH_ENGINES_AVAILABLE:
        sources = tuple(get_available_engines())
        if not sources:
            sources = ("bing", "baidu", "sogou", "so360")
    else:
        sources = ("bing", "baidu", "sogou", "so360")
    state = load_seed_state()
    count = min(max(1, limit), len(sources))
    cursor = int(state.get("source_cursor", 0)) % len(sources)
    selected = [sources[(cursor + index) % len(sources)] for index in range(count)]
    state["source_cursor"] = (cursor + count) % len(sources)
    save_seed_state(state)
    return selected


def parse_search_body(body, query, source):
    body = unquote(unquote(html.unescape(body))).replace("\\/", "/")
    found = {}
    for match in re.findall(r"(?:https?:)?//pay\.ldxp\.cn/shop/([A-Za-z0-9._-]+)", body, re.I):
        token = match.split("?")[0].split("#")[0]
        if token:
            found[token] = {"source": source, "keyword": query}
    for goods_key in re.findall(r"(?:https?:)?//pay\.ldxp\.cn/item/([A-Za-z0-9_-]+)", body, re.I):
        found["@item:" + goods_key.split("?")[0].split("#")[0]] = {
            "source": source + ":item", "keyword": query,
        }
    return found


def search_engine(url, query, source):
    time.sleep(SEARCH_GAP)
    request = Request(url + quote_plus(query), headers={"User-Agent": UA, "Accept": "text/html"})
    with urlopen(request, timeout=EXTERNAL_SEARCH_TIMEOUT, context=ssl.create_default_context()) as response:
        return parse_search_body(read_response(response).decode("utf-8", "ignore"), query, source)


def search_bing(query, page=0):
    first = 1 + page * 50
    return search_engine(
        "https://www.bing.com/search?count=50&first={}&q=".format(first), query, "bing:p{}".format(page + 1)
    )


def search_baidu(query):
    return search_engine("https://www.baidu.com/s?wd=", query, "baidu")


def search_sogou(query):
    return search_engine("https://www.sogou.com/web?query=", query, "sogou")


def search_so360(query):
    return search_engine("https://www.so.com/s?q=", query, "so360")


def discover_sitemap_links():
    """Monitor public sitemaps as an independent, low-cost discovery source."""
    if platform_cooldown_remaining() > 0:
        return {}, [], 0
    try:
        REQUEST_GATE.wait()
        request = Request(BASE + "/sitemap.xml", headers={"User-Agent": UA, "Accept": "application/xml,text/xml"})
        with urlopen(request, timeout=SEARCH_TIMEOUT, context=ssl.create_default_context()) as response:
            body = unquote(html.unescape(read_response(response).decode("utf-8", "ignore"))).replace("\\/", "/")
    except HTTPError as exc:
        if exc.code == 403:
            mark_platform_blocked()
        print("sitemap skipped: {}".format(exc), file=sys.stderr)
        return {}, [], 1
    except Exception as exc:
        print("sitemap skipped: {}".format(exc), file=sys.stderr)
        return {}, [], 1
    shops = {
        token: {"source": "sitemap", "keyword": "sitemap.xml"}
        for token in re.findall(r"https?://pay\.ldxp\.cn/shop/([A-Za-z0-9._-]+)", body, re.I)
    }
    items = re.findall(r"https?://pay\.ldxp\.cn/item/([A-Za-z0-9_-]+)", body, re.I)
    return shops, items, 0


def fetch_goods_owner(goods_key):
    try:
        payload = request_json("/shopApi/Shop/goodsInfo", {"goods_key": goods_key}, goods_key)
        data = payload.get("data") or {}
        user = data.get("user") or {}
        token = user.get("token")
        if token:
            return token, {"source": "item-api", "keyword": data.get("name", "")}
    except Exception as exc:
        print("item {} skipped: {}".format(goods_key, exc), file=sys.stderr)
    return None, None


def run_search_source(name, queries):
    """Run one external source sequentially; sources run in parallel."""
    found = {}
    failures = 0
    errors = 0
    requests = 0
    if name == "bing":
        calls = ((query, page) for query in queries for page in range(BING_PAGES))
        search = lambda query, page: search_bing(query, page)
    else:
        functions = {
            "baidu": search_baidu,
            "sogou": search_sogou,
            "so360": search_so360,
        }
        calls = ((query, None) for query in queries)
        search = lambda query, page: functions[name](query)
    for query, page in calls:
        if failures >= 3:
            break
        requests += 1
        try:
            result = search(query, page)
            found.update(result)
            failures = 0
        except Exception as exc:
            failures += 1
            errors += 1
            print("{} search skipped: {}".format(name, exc), file=sys.stderr)
    return found, errors, requests


def search_new_shops():
    known = load_known_tokens()
    names = load_recursive_product_names(fetch_seed_names())
    base_budget = max(1, SEARCH_QUERY_BUDGET // 4)
    product_budget = max(1, SEARCH_QUERY_BUDGET - base_budget)
    queries = next_base_queries(base_budget) + next_seed_queries(names, product_budget)
    search_sources = next_search_sources(SEARCH_SOURCES_PER_RUN)
    search_requests = 0
    candidates = {}
    error_count = 0
    source_hits = {
        "bing": 0,
        "baidu": 0,
        "sogou": 0,
        "so360": 0,
        "wayback": 0,
        "commoncrawl": 0,
        "urlscan": 0,
        "sourcegraph": 0,
    }
    history_stats = {
        "requests": 0,
        "wayback_shops": 0,
        "wayback_items": 0,
        "commoncrawl_shops": 0,
        "commoncrawl_items": 0,
        "commoncrawl_indexes": 0,
        "urlscan_shops": 0,
        "urlscan_items": 0,
        "sourcegraph_shops": 0,
        "sourcegraph_items": 0,
        "sourcegraph_relevant": 0,
        "errors": 0,
    }
    history_items = []
    try:
        history_candidates, history_items, history_stats = discover_history_urls(
            HISTORY_STATE_FILE, UA, timeout=45, commoncrawl_batch=COMMONCRAWL_BATCH
        )
        candidates.update(history_candidates)
        source_hits["wayback"] = history_stats["wayback_shops"]
        source_hits["commoncrawl"] = history_stats["commoncrawl_shops"]
        source_hits["urlscan"] = history_stats["urlscan_shops"]
        source_hits["sourcegraph"] = history_stats["sourcegraph_shops"]
        record_candidates(history_candidates)
        record_item_links(history_items)
        error_count += history_stats["errors"]
    except Exception as exc:
        error_count += 1
        print("historical URL discovery skipped: {}".format(exc), file=sys.stderr)
    with ThreadPoolExecutor(max_workers=len(search_sources)) as pool:
        futures = {
            pool.submit(run_search_source, name, queries): name
            for name in search_sources
        }
        for future in as_completed(futures):
            name = futures[future]
            try:
                found, source_errors, source_requests = future.result()
                candidates.update(found)
                source_hits[name] += len(found)
                error_count += source_errors
                search_requests += source_requests
            except Exception as exc:
                error_count += 1
                print("{} search worker failed: {}".format(name, exc), file=sys.stderr)
    sitemap_shops, sitemap_items, sitemap_errors = discover_sitemap_links()
    error_count += sitemap_errors
    candidates.update(sitemap_shops)
    search_item_keys = [key[6:] for key in candidates if key.startswith("@item:")]
    record_item_links(search_item_keys + sitemap_items)
    item_keys = list(dict.fromkeys(
        search_item_keys + sitemap_items + history_items + load_pending_item_links()
    ))
    lookup_keys = [] if platform_cooldown_remaining() > 0 else item_keys[:MAX_ITEM_LOOKUPS]
    for goods_key in lookup_keys:
        token, meta = fetch_goods_owner(goods_key)
        if token:
            update_item_link(goods_key, "resolved", token)
            if token not in known:
                candidates[token] = meta
        else:
            error_count += 1
            update_item_link(goods_key, "retry", error="item owner unavailable")
    candidates = {token: meta for token, meta in candidates.items()
                  if not token.startswith("@item:") and token not in known}
    record_candidates(candidates)
    stats = {
        "recursive_names": len(names),
        "queries_run": search_requests + history_stats["requests"],
        "item_links": len(item_keys),
        "candidates_found": len(candidates),
        "sitemap_shops": len(sitemap_shops),
        "source_hits": source_hits,
        "history_shops": (
            history_stats["wayback_shops"]
            + history_stats["commoncrawl_shops"]
            + history_stats["sourcegraph_shops"]
        ),
        "history_items": (
            history_stats["wayback_items"]
            + history_stats["commoncrawl_items"]
            + history_stats["sourcegraph_items"]
        ),
        "history_indexes": history_stats["commoncrawl_indexes"],
        "urlscan_shops": history_stats["urlscan_shops"],
        "urlscan_items": history_stats["urlscan_items"],
        "sourcegraph_shops": history_stats["sourcegraph_shops"],
        "sourcegraph_items": history_stats["sourcegraph_items"],
        "sourcegraph_relevant": history_stats["sourcegraph_relevant"],
        "errors": error_count,
    }
    print("recursive names: {}, requests: {}, item links: {}, sitemap shops: {}, new shop candidates: {}".format(
        stats["recursive_names"], stats["queries_run"], stats["item_links"],
        stats["sitemap_shops"], stats["candidates_found"]), flush=True)
    return candidates, stats


def fetch_shop_info(token):
    payload = request_json("/shopApi/Shop/info", {"token": token}, token)
    if payload.get("code") != 1:
        return None
    info = payload.get("data", {})
    related_values = []
    for button in info.get("link_buttons") or []:
        if isinstance(button, dict):
            related_values.extend(
                str(button.get(key) or "")
                for key in ("name", "title", "text", "label", "link", "url", "href")
            )
        elif button:
            related_values.append(str(button))
    for script in info.get("js") or []:
        if script:
            related_values.append(str(script))
    return {
        "token": token,
        "name": info.get("nickname", token),
        "link": info.get("link", BASE + "/shop/" + token),
        "description": (info.get("description") or "")[:500],
        "related": " ".join(related_values)[:3000],
        "sell_count": int(info.get("sell_count") or 0),
        "avatar": info.get("avatar", ""),
    }


def fetch_and_store(shop_info):
    token = shop_info["token"]
    now = int(time.time())
    # Fetch upstream data before opening SQLite. Slow search/API responses must
    # never hold a write transaction and stall the dashboard.
    products = fetch_goods_pages(token, "card")
    record_discovery_keywords(products, token, "card")
    extract_catalog_links(products, token)
    extract_catalog_links([{
        "name": shop_info.get("name", token),
        "description": shop_info.get("description", ""),
        "link": shop_info.get("link", ""),
        "related": shop_info.get("related", ""),
    }], token)
    target_products = []
    for product in products:
        name = product.get("name", "")
        text = (name + " " + clean_name(product.get("description", ""))[:500]).lower()
        if any(k in text for k in ("gpt", "chatgpt", "openai")):
            target_products.append(product)
    # Historical indexes contain every kind of store.  Only persist stores that
    # currently expose at least one GPT-related product.
    if not target_products:
        return 0
    conn = db_connect(timeout=20)
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO shops(token,name,link,description,sell_count,avatar,first_seen,last_seen,active)
        VALUES(?,?,?,?,?,?,?,?,1)
        ON CONFLICT(token) DO UPDATE SET name=excluded.name,link=excluded.link,
        description=excluded.description,sell_count=excluded.sell_count,
        avatar=excluded.avatar,last_seen=excluded.last_seen,active=1
    """, (token, shop_info["name"], shop_info["link"], shop_info["description"],
          shop_info["sell_count"], shop_info["avatar"], now, now))
    count = 0
    for product in target_products:
        name = product.get("name", "")
        category = product.get("category") or {}
        cursor.execute("""
            INSERT INTO goods(goods_key,shop_token,name,link,image,category,first_seen,last_seen,active)
            VALUES(?,?,?,?,?,?,?,?,1)
            ON CONFLICT(goods_key) DO UPDATE SET shop_token=excluded.shop_token,
            name=excluded.name,link=excluded.link,image=excluded.image,
            category=excluded.category,last_seen=excluded.last_seen,active=1
        """, (product["goods_key"], token, name, product.get("link", ""), product.get("image", ""),
              category.get("name", ""), now, now))
        extension = product.get("extend") or {}
        cursor.execute("""
            INSERT INTO price_snapshots(goods_key,price,market_price,stock,timestamp)
            VALUES(?,?,?,?,?)
            ON CONFLICT(goods_key,timestamp) DO UPDATE SET
            price=excluded.price,market_price=excluded.market_price,
            stock=excluded.stock
        """, (product["goods_key"], float(product.get("price") or 0),
              float(product.get("market_price") or 0),
              int(extension.get("stock_count") or 0), now))
        count += 1
    conn.commit()
    conn.close()
    return count


def candidate_priority(token, metadata):
    text = "{} {}".format(token, metadata.get("keyword", "")).lower()
    relevant = 0 if has_relevant_name_term(text) else 1
    source = metadata.get("source", "")
    source_rank = 0 if source.startswith(("item-api", "catalog", "product")) else 1
    return relevant, source_rank, token.lower()


def discover():
    ensure_candidate_schema()
    started = int(time.time())
    with db_connect(timeout=20) as conn:
        cursor = conn.execute(
            "INSERT INTO discovery_runs(started_at,status) VALUES(?,?)", (started, "running")
        )
        run_id = cursor.lastrowid
    known = load_known_tokens()
    verified = 0
    error_count = 0
    stats = {"recursive_names": 0, "queries_run": 0, "item_links": 0,
             "candidates_found": 0, "sitemap_shops": 0,
             "source_hits": {"bing": 0, "baidu": 0, "sogou": 0, "so360": 0,
                             "wayback": 0, "commoncrawl": 0, "urlscan": 0,
                             "sourcegraph": 0},
             "history_shops": 0, "history_items": 0, "history_indexes": 0,
             "urlscan_shops": 0, "urlscan_items": 0,
             "sourcegraph_shops": 0, "sourcegraph_items": 0,
             "sourcegraph_relevant": 0,
             "errors": 0}
    failure = None
    message = ""
    try:
        if platform_cooldown_remaining() <= 0:
            try:
                seed_info = fetch_shop_info(SEED_TOKEN)
                if seed_info:
                    count = fetch_and_store(seed_info)
                    if count:
                        known.add(SEED_TOKEN)
            except Exception as exc:
                error_count += 1
                print("seed shop skipped: {}".format(exc), file=sys.stderr)

        candidates = load_pending_candidates()
        new_candidates, stats = search_new_shops()
        candidates.update(new_candidates)
        error_count += stats["errors"]
        # Verify a small, relevance-prioritized batch only when the shared
        # platform cooldown is clear. Historical candidates remain queued.
        ordered_candidates = sorted(
            candidates, key=lambda token: candidate_priority(token, candidates[token])
        )
        if platform_cooldown_remaining() > 0:
            ordered_candidates = []
        for token in ordered_candidates[:MAX_NEW_SHOPS_PER_RUN]:
            try:
                info = fetch_shop_info(token)
                if info:
                    count = fetch_and_store(info)
                    print("checked {} ({} GPT products)".format(token, count), flush=True)
                    if count:
                        if token not in known:
                            verified += 1
                        known.add(token)
                        update_candidate(token, "verified")
                    else:
                        update_candidate(token, "not_gpt", "no current GPT products")
                else:
                    error_count += 1
                    update_candidate(token, "retry", "shop info returned no data")
            except PlatformCooldown as exc:
                print("candidate verification paused: {}".format(exc), file=sys.stderr)
                break
            except Exception as exc:
                error_count += 1
                print("{} skipped: {}".format(token, exc), file=sys.stderr)
                update_candidate(token, "retry", str(exc))
        message = (
            "搜索请求 {queries}，商品链接 {items}，候选店铺 {candidates}，"
            "新验证 {verified}，已知店铺 {known}，站点地图店铺 {sitemap}；"
            "来源命中 Bing {bing}/百度 {baidu}/搜狗 {sogou}/360 {so360}/"
            "Wayback {wayback}/CommonCrawl {commoncrawl}/URLScan {urlscan}/"
            "Sourcegraph {sourcegraph}；"
            "历史索引店铺 {history_shops}/商品 {history_items}/CC批次 {history_indexes}/"
            "URLScan商品 {urlscan_items}/Sourcegraph商品 {sourcegraph_items}/"
            "Sourcegraph相关 {sourcegraph_relevant}"
        ).format(queries=stats["queries_run"], items=stats["item_links"],
                 candidates=stats["candidates_found"], verified=verified,
                 known=len(known), sitemap=stats["sitemap_shops"],
                 history_shops=stats["history_shops"],
                 history_items=stats["history_items"],
                 history_indexes=stats["history_indexes"],
                 urlscan_items=stats["urlscan_items"],
                 sourcegraph_items=stats["sourcegraph_items"],
                 sourcegraph_relevant=stats["sourcegraph_relevant"],
                 **stats["source_hits"])
    except Exception as exc:
        failure = exc
        error_count += 1
        message = str(exc)[:500]
    finally:
        # Persist only verified stores. Temporary failures and stale results remain
        # eligible for later retries.
        save_known_tokens(known)
        status = (
            "partial" if isinstance(failure, DiscoveryInterrupted)
            else "failed" if failure
            else "partial" if error_count
            else "success"
        )
        with db_connect(timeout=20) as conn:
            conn.execute("""
                UPDATE discovery_runs SET finished_at=?,status=?,recursive_names=?,
                queries_run=?,item_links=?,candidates_found=?,shops_verified=?,
                known_shops=?,error_count=?,message=? WHERE id=?
            """, (int(time.time()), status, stats["recursive_names"], stats["queries_run"],
                  stats["item_links"], stats["candidates_found"], verified, len(known),
                  error_count, message, run_id))
        bump_data_version()
    print("discovery complete: {}".format(message), flush=True)
    if failure and not isinstance(failure, DiscoveryInterrupted):
        raise failure


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)
    with distributed_lock(
        "discovery", ttl=300, wait=0, auto_renew=True
    ) as acquired:
        if not acquired:
            print("another discovery run is already active", file=sys.stderr)
            raise SystemExit(0)
        # Collection and discovery update overlapping keyword/link tables.
        # Keep their DB phases mutually exclusive across collector hosts.
        with distributed_lock(
            "collection", ttl=300, wait=0, auto_renew=True
        ) as collection_idle:
            if not collection_idle:
                print("collection is active; discovery deferred", flush=True)
                raise SystemExit(0)
            # The low-price sentinel can safely overlap the full collector
            # because both use per-shop locks. Discovery writes broader
            # keyword/link state, so keep it mutually exclusive with a
            # sentinel cycle as well.
            with distributed_lock(
                "sentinel", ttl=300, wait=0, auto_renew=True
            ) as sentinel_idle:
                if not sentinel_idle:
                    print("price sentinel is active; discovery deferred", flush=True)
                    raise SystemExit(0)
                discover()
