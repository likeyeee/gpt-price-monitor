#!/usr/bin/env python3
"""GPT account product monitor web application."""
import gzip
import hashlib
import hmac
import html
import json
import os
import secrets
import statistics
import threading
import time
from flask import Flask, Response, request
from http.server import HTTPServer, BaseHTTPRequestHandler
from socketserver import ThreadingMixIn
from urllib.parse import parse_qs, urlparse

from cache_backend import (
    client as redis_client,
    data_version,
    distributed_lock,
    get_bytes as redis_get_bytes,
    key as redis_key,
    redis_health,
    set_bytes as redis_set_bytes,
)
from storage import DB_ERRORS, DB_PATH, connect as storage_connect, is_mysql


DB_PATH = os.environ.get(
    "GPT_MONITOR_DB",
    os.path.expanduser("~/.hermes/gpt_plus_monitor.db"),
)
CACHE_DIR = os.environ.get(
    "GPT_MONITOR_CACHE_DIR",
    os.path.expanduser("~/.cache/gpt-price-monitor-api"),
)
MEMORY_CACHE_TTL = 10
DISK_CACHE_TTL = 300
CACHE_STALE_TTL = 1800
HTTP_CACHE_SECONDS = 15
WEB_SESSION_TTL = 12 * 3600
WEB_SESSION_BUCKET_SECONDS = 10 * 60
WEB_SESSION_BUCKET_LIMIT = 120
WEB_IP_BUCKET_LIMIT = 300
WEB_COOKIE_PATH = os.environ.get("GPT_WEB_COOKIE_PATH", "/").strip() or "/"
if not WEB_COOKIE_PATH.startswith("/"):
    raise RuntimeError("GPT_WEB_COOKIE_PATH must start with /")
if WEB_COOKIE_PATH != "/":
    WEB_COOKIE_PATH = WEB_COOKIE_PATH.rstrip("/")
WEB_COOKIE_SECURE = os.environ.get(
    "GPT_WEB_COOKIE_SECURE", "0"
).strip().lower() in ("1", "true", "yes", "on")
_WEB_SECRET_VALUE = os.environ.get("GPT_WEB_SESSION_SECRET") or os.environ.get(
    "GPT_MYSQL_PASSWORD", "local-development-secret"
)
WEB_SESSION_SECRET = hashlib.sha256(
    ("gpt-web-session|" + _WEB_SECRET_VALUE).encode("utf-8")
).digest()
SUSPICIOUS_USER_AGENTS = (
    "curl/", "wget/", "python-requests", "python-urllib", "aiohttp",
    "scrapy", "go-http-client", "libwww-perl", "httpclient", "apachebench",
)
_MEMORY_CACHE = {}
_MEMORY_CACHE_LOCK = threading.RLock()
_CACHE_REFRESHING = set()
_CACHE_REFRESH_LOCK = threading.Lock()
_WEB_RATE_FALLBACK = {}
_WEB_RATE_LOCK = threading.RLock()
WEB_ERRORS = (ValueError,) + DB_ERRORS

CORE_KEYWORDS = ("gpt", "chatgpt", "openai")
ACCOUNT_KEYWORDS = (
    "plus", "pro", "team", "api", "账号", "成品", "代充", "直充",
    "充值", "订阅", "会员", "额度", "共享", "独享", "月卡", "年卡",
)


def web_client_fingerprint():
    # Do not bind a browser session to its source IP. Mobile networks, IPv4/IPv6
    # gateways and privacy relays can legitimately change egress IP between the
    # page request and later API refreshes. Abuse is still controlled by the
    # independently enforced per-IP and per-session Redis rate limits.
    user_agent = request.headers.get("User-Agent", "")[:512]
    browser_scope = request.host.lower() + "|" + user_agent
    return hashlib.sha256(browser_scope.encode("utf-8")).hexdigest()[:24]


def web_signature(value):
    return hmac.new(WEB_SESSION_SECRET, value.encode("utf-8"), hashlib.sha256).hexdigest()


def issue_web_session():
    issued_at = int(time.time())
    nonce = secrets.token_urlsafe(18)
    payload = "{}.{}.{}".format(issued_at, nonce, web_client_fingerprint())
    session_token = payload + "." + web_signature(payload)
    api_token = web_signature("api|" + session_token)
    return session_token, api_token


def reusable_web_session():
    """Reuse a still-valid browser session instead of rotating it on page reloads."""
    session_token = request.cookies.get("gpt_session", "")
    parts = session_token.split(".")
    if len(parts) != 4:
        return None
    issued_raw, _nonce, fingerprint, signature = parts
    try:
        issued_at = int(issued_raw)
    except ValueError:
        return None
    now = int(time.time())
    payload = ".".join(parts[:3])
    if issued_at > now + 60 or now - issued_at > WEB_SESSION_TTL:
        return None
    if not hmac.compare_digest(signature, web_signature(payload)):
        return None
    if not hmac.compare_digest(fingerprint, web_client_fingerprint()):
        return None
    return session_token, web_signature("api|" + session_token)


def increment_web_limit(name, limit, ttl):
    connection = redis_client()
    if connection is not None:
        try:
            count = int(connection.incr(redis_key("web", "rate", name)))
            if count == 1:
                connection.expire(redis_key("web", "rate", name), int(ttl))
            return count <= limit
        except Exception:
            pass
    now = time.time()
    with _WEB_RATE_LOCK:
        expired = [key for key, value in _WEB_RATE_FALLBACK.items() if value[1] <= now]
        for key in expired:
            _WEB_RATE_FALLBACK.pop(key, None)
        count, _expires = _WEB_RATE_FALLBACK.get(name, (0, now + ttl))
        count += 1
        _WEB_RATE_FALLBACK[name] = (count, now + ttl)
        return count <= limit


def validate_web_session():
    user_agent = request.headers.get("User-Agent", "").lower()
    if not user_agent or any(value in user_agent for value in SUSPICIOUS_USER_AGENTS):
        return "客户端不受支持", 403
    fetch_site = request.headers.get("Sec-Fetch-Site", "")
    if fetch_site and fetch_site != "same-origin":
        return "仅允许同源访问", 403
    origin = request.headers.get("Origin", "").rstrip("/")
    expected_origin = "{}://{}".format(
        request.headers.get("X-Forwarded-Proto") or request.scheme,
        request.host,
    ).rstrip("/")
    if origin and origin != expected_origin:
        return "来源校验失败", 403
    session_token = request.cookies.get("gpt_session", "")
    supplied_api_token = request.headers.get("X-GPT-Token", "")
    parts = session_token.split(".")
    if len(parts) != 4:
        return "请从网站首页建立访问会话", 401
    issued_raw, nonce, fingerprint, signature = parts
    try:
        issued_at = int(issued_raw)
    except ValueError:
        return "访问会话无效", 401
    now = int(time.time())
    payload = ".".join(parts[:3])
    if issued_at > now + 60 or now - issued_at > WEB_SESSION_TTL:
        return "访问会话已过期，请刷新页面", 401
    if not hmac.compare_digest(signature, web_signature(payload)):
        return "访问会话无效", 401
    if not hmac.compare_digest(fingerprint, web_client_fingerprint()):
        return "访问环境已变化，请刷新页面", 401
    expected_api_token = web_signature("api|" + session_token)
    if not supplied_api_token or not hmac.compare_digest(
        supplied_api_token, expected_api_token
    ):
        return "接口令牌无效", 401
    bucket = now // WEB_SESSION_BUCKET_SECONDS
    if not increment_web_limit(
        "session:{}:{}".format(nonce, bucket),
        WEB_SESSION_BUCKET_LIMIT,
        WEB_SESSION_BUCKET_SECONDS + 60,
    ):
        return "当前会话请求过于频繁", 429
    ip_hash = hashlib.sha256(
        (request.headers.get("X-Real-IP") or request.remote_addr or "").encode("utf-8")
    ).hexdigest()[:20]
    if not increment_web_limit(
        "ip:{}:{}".format(ip_hash, bucket),
        WEB_IP_BUCKET_LIMIT,
        WEB_SESSION_BUCKET_SECONDS + 60,
    ):
        return "当前网络请求过于频繁", 429
    return None


def is_gpt_account_product(name):
    text = (name or "").lower()
    return any(word in text for word in CORE_KEYWORDS) and any(
        word in text for word in ACCOUNT_KEYWORDS
    )


def product_focus(name):
    text = (name or "").lower()
    if "k12" in text or "team k12" in text:
        return "K12"
    if "plus" in text:
        return "PLUS"
    if "gpt" in text or "chatgpt" in text:
        return "GPT"
    return "OTHER"


def db_connect():
    conn = storage_connect(mapping=True, timeout=10)
    if not is_mysql():
        conn.execute("PRAGMA temp_store=MEMORY")
    return conn


def db_signature():
    """Return a signature of public data, excluding private crawler records."""
    try:
        with db_connect() as conn:
            snapshot_id = conn.execute(
                "SELECT COALESCE(MAX(id),0) FROM price_snapshots"
            ).fetchone()[0]
            goods_state = conn.execute(
                "SELECT COUNT(*),COALESCE(MAX(last_seen),0) FROM goods"
            ).fetchone()
            shops_state = conn.execute(
                "SELECT COUNT(*),COALESCE(MAX(last_seen),0) FROM shops"
            ).fetchone()
            run = conn.execute(
                "SELECT id,status,COALESCE(finished_at,0) FROM collection_runs "
                "ORDER BY id DESC LIMIT 1"
            ).fetchone()
        return [
            int(snapshot_id or 0),
            int(goods_state[0] or 0),
            int(goods_state[1] or 0),
            int(shops_state[0] or 0),
            int(shops_state[1] or 0),
            int(run[0] or 0) if run else 0,
            str(run[1] or "") if run else "",
            int(run[2] or 0) if run else 0,
        ]
    except DB_ERRORS:
        try:
            stat_result = os.stat(DB_PATH)
            return [stat_result.st_mtime_ns, stat_result.st_size]
        except FileNotFoundError:
            return [0, 0]


def _decode_cache_payload(raw_payload):
    if not raw_payload:
        return None
    try:
        return json.loads(gzip.decompress(raw_payload).decode("utf-8"))
    except (ValueError, KeyError, TypeError, gzip.BadGzipFile):
        return None


def _remember_cache_value(cache_name, payload):
    with _MEMORY_CACHE_LOCK:
        _MEMORY_CACHE[cache_name] = {
            "signature": str(payload.get("signature") or ""),
            "stored_at": float(payload.get("stored_at") or time.time()),
            "value": payload["value"],
        }
    return payload["value"]


def _store_cache_value(cache_name, cache_path, value):
    signature = data_version(
        lambda: json.dumps(db_signature(), separators=(",", ":"))
    )
    stored_at = time.time()
    payload = {
        "signature": signature,
        "stored_at": stored_at,
        "value": value,
    }
    _remember_cache_value(cache_name, payload)
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        temporary = "{}.{}.{}.tmp".format(
            cache_path, os.getpid(), threading.get_ident()
        )
        encoded = json.dumps(
            payload,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        compressed = gzip.compress(encoded, compresslevel=5)
        redis_set_bytes(cache_name, compressed, CACHE_STALE_TTL)
        with open(temporary, "wb") as cache_file:
            cache_file.write(compressed)
        os.replace(temporary, cache_path)
    except OSError:
        try:
            os.unlink(temporary)
        except (OSError, UnboundLocalError):
            pass
    return value


def _schedule_cache_refresh(cache_name, cache_path, builder, digest):
    """Refresh an expired cache once while callers keep receiving stale data."""
    with _CACHE_REFRESH_LOCK:
        if cache_name in _CACHE_REFRESHING:
            return
        _CACHE_REFRESHING.add(cache_name)

    def refresh_in_background():
        try:
            with distributed_lock(
                "web-cache:" + digest, ttl=90, wait=0
            ) as acquired:
                if acquired:
                    _store_cache_value(cache_name, cache_path, builder())
        except Exception:
            # The last successful payload remains available for the next retry.
            pass
        finally:
            with _CACHE_REFRESH_LOCK:
                _CACHE_REFRESHING.discard(cache_name)

    threading.Thread(
        target=refresh_in_background,
        name="web-cache-refresh-" + digest[:10],
        daemon=True,
    ).start()


def cached_data(cache_name, builder):
    """Three-level stale-while-revalidate cache without cold-start blank pages."""
    signature = data_version(
        lambda: json.dumps(db_signature(), separators=(",", ":"))
    )
    now = time.time()
    stale_payload = None
    with _MEMORY_CACHE_LOCK:
        entry = _MEMORY_CACHE.get(cache_name)
        if entry:
            age = now - float(entry.get("stored_at") or 0)
            if entry.get("signature") == signature and age <= MEMORY_CACHE_TTL:
                return entry["value"]
            if age <= CACHE_STALE_TTL:
                stale_payload = entry

    digest = hashlib.sha256(cache_name.encode("utf-8")).hexdigest()
    cache_path = os.path.join(CACHE_DIR, digest + ".json.gz")
    shared_payload = _decode_cache_payload(redis_get_bytes(cache_name))
    if shared_payload:
        age = now - float(shared_payload.get("stored_at") or 0)
        if shared_payload.get("signature") == signature:
            return _remember_cache_value(cache_name, shared_payload)
        if age <= CACHE_STALE_TTL:
            stale_payload = shared_payload

    disk_payload = None
    try:
        with open(cache_path, "rb") as cache_file:
            disk_payload = _decode_cache_payload(cache_file.read())
    except OSError:
        pass
    if disk_payload:
        age = now - float(disk_payload.get("stored_at") or 0)
        if (
            disk_payload.get("signature") == signature
            and age <= DISK_CACHE_TTL
        ):
            return _remember_cache_value(cache_name, disk_payload)
        if stale_payload is None and age <= CACHE_STALE_TTL:
            stale_payload = disk_payload

    if stale_payload is not None:
        _schedule_cache_refresh(cache_name, cache_path, builder, digest)
        return _remember_cache_value(cache_name, stale_payload)

    # There is no prior payload to serve. Only one worker performs the first
    # build; peers wait briefly and then reuse the result from Redis.
    with distributed_lock(
        "web-cache:" + digest, ttl=90, wait=15
    ) as acquired:
        if acquired:
            return _store_cache_value(cache_name, cache_path, builder())
        shared_payload = _decode_cache_payload(redis_get_bytes(cache_name))
        if shared_payload:
            return _remember_cache_value(cache_name, shared_payload)
    return _store_cache_value(cache_name, cache_path, builder())


def latest_goods():
    cutoff_24h = int(time.time()) - 86400
    query = """
        SELECT g.goods_key, g.name, g.link, g.last_seen,
               s.token AS shop_token, s.name AS shop_name,
               p.price, p.market_price, p.stock,
               p.timestamp AS snapshot_time,
               h.first_price AS price_24h_first,
               h.low_price AS price_24h_low,
               h.high_price AS price_24h_high,
               alert.old_price AS alert_old_price,
               alert.new_price AS alert_new_price,
               alert.reason AS alert_reason,
               alert.confirmed_at AS alert_time
          FROM goods g
          JOIN shops s ON s.token=g.shop_token
          LEFT JOIN (
            SELECT source.goods_key, source.price, source.market_price,
                   source.stock, source.timestamp
              FROM price_snapshots source
              JOIN (
                    SELECT goods_key, MAX(id) AS latest_id
                      FROM price_snapshots
                     GROUP BY goods_key
                   ) latest ON latest.latest_id=source.id
          ) p ON p.goods_key=g.goods_key
          LEFT JOIN (
            SELECT summary.goods_key, first_snapshot.price AS first_price,
                   summary.low_price, summary.high_price
              FROM (
                    SELECT goods_key, MIN(id) AS first_id,
                           MIN(price) AS low_price, MAX(price) AS high_price
                      FROM price_snapshots
                     WHERE timestamp>=? AND price>0
                     GROUP BY goods_key
                   ) summary
              JOIN price_snapshots first_snapshot
                ON first_snapshot.id=summary.first_id
          ) h ON h.goods_key=g.goods_key
          LEFT JOIN (
            SELECT source.goods_key,source.old_price,source.new_price,
                   source.reason,source.confirmed_at
              FROM low_price_alerts source
              JOIN (
                    SELECT goods_key,MAX(id) AS latest_id
                      FROM low_price_alerts
                     WHERE status='confirmed' AND confirmed_at>=?
                     GROUP BY goods_key
                   ) latest_alert ON latest_alert.latest_id=source.id
          ) alert ON alert.goods_key=g.goods_key
         WHERE g.active=1 AND s.active=1
    """
    with db_connect() as conn:
        rows = [
            dict(row)
            for row in conn.execute(
                query, (cutoff_24h, int(time.time()) - 6 * 3600)
            ).fetchall()
        ]
        previous_prices = {}
        if is_mysql():
            pair_rows = conn.execute(
                "SELECT goods_key,"
                "SUBSTRING_INDEX(SUBSTRING_INDEX("
                "GROUP_CONCAT(price ORDER BY id DESC),',',2),',',-1) "
                "AS previous_price,COUNT(*) AS samples "
                "FROM price_snapshots WHERE timestamp>=? "
                "GROUP BY goods_key HAVING COUNT(*)>=2",
                (int(time.time()) - 3 * 86400,),
            ).fetchall()
            previous_prices = {
                row["goods_key"]: float(row["previous_price"])
                for row in pair_rows
            }
        else:
            pair_rows = conn.execute(
                "SELECT goods_key,price FROM price_snapshots "
                "WHERE timestamp>=? ORDER BY goods_key,id DESC",
                (int(time.time()) - 3 * 86400,),
            ).fetchall()
            seen_counts = {}
            for pair in pair_rows:
                goods_key = pair["goods_key"]
                seen_counts[goods_key] = seen_counts.get(goods_key, 0) + 1
                if seen_counts[goods_key] == 2:
                    previous_prices[goods_key] = float(pair["price"])
    goods = []
    for row in rows:
        if not is_gpt_account_product(row.get("name")):
            continue
        for key in ("price", "market_price"):
            row[key] = round(float(row.get(key) or 0), 2)
        for key in ("price_24h_first", "price_24h_low", "price_24h_high"):
            row[key] = round(float(row.get(key) or row["price"]), 2)
        price_first = row["price_24h_first"]
        previous_price = round(
            float(previous_prices.get(row["goods_key"], row["price"])), 2
        )
        last_change = round(row["price"] - previous_price, 2)
        row["previous_price"] = previous_price
        row["price_change"] = last_change
        row["price_change_percent"] = round(
            last_change / previous_price * 100, 2
        ) if previous_price > 0 else 0
        row["price_changed"] = abs(last_change) >= 0.01
        price_change = round(row["price"] - price_first, 2)
        row["price_change_24h"] = price_change
        row["price_change_percent_24h"] = round(
            price_change / price_first * 100, 2
        ) if price_first > 0 else 0
        row["price_changed_24h"] = (
            row["price_24h_high"] - row["price_24h_low"] >= 0.01
        )
        row["price_volatility_24h"] = round(
            (row["price_24h_high"] - row["price_24h_low"])
            / row["price_24h_low"] * 100,
            2,
        ) if row["price_24h_low"] > 0 else 0
        row["stock"] = int(row.get("stock") or 0)
        alert_old_price = round(float(row.get("alert_old_price") or 0), 2)
        alert_new_price = round(float(row.get("alert_new_price") or 0), 2)
        row["alert_old_price"] = alert_old_price
        row["alert_new_price"] = alert_new_price
        row["alert_time"] = int(row.get("alert_time") or 0)
        row["sudden_low"] = bool(
            row["alert_time"]
            and row["stock"] > 0
            and abs(row["price"] - alert_new_price) < 0.01
        )
        row["alert_drop_percent"] = round(
            (alert_old_price - alert_new_price) / alert_old_price * 100, 2
        ) if alert_old_price > alert_new_price > 0 else 0
        row["active"] = 1
        row["focus"] = product_focus(row.get("name"))
        row["low_price"] = 0 < row["price"] <= 10
        row["priority"] = 0 if row["low_price"] else 1 if row["focus"] == "K12" else 2 if row["focus"] == "PLUS" else 3
        goods.append(row)
    goods.sort(key=lambda item: (
        0 if item["stock"] > 0 else 1,
        item["priority"],
        item["price"] if item["price"] > 0 else float("inf"),
        item["name"].lower(),
    ))
    return goods


def keyword_goods_keys(keyword):
    """Return active GPT-account goods matching a category keyword."""
    needle = (keyword or "").strip().lower()
    with db_connect() as conn:
        rows = conn.execute(
            "SELECT g.goods_key, g.name, s.name AS shop_name "
            "FROM goods g JOIN shops s ON s.token=g.shop_token "
            "WHERE g.active=1 AND s.active=1"
        ).fetchall()
    keys = []
    for row in rows:
        name = row["name"] or ""
        if not is_gpt_account_product(name):
            continue
        haystack = (name + " " + (row["shop_name"] or "")).lower()
        if not needle or needle in haystack:
            keys.append(row["goods_key"])
    return keys


def public_update_summary(limit=16):
    """Return a privacy-safe update feed without raw run or candidate records."""
    updates = []
    last_completed_run = 0
    recent_data_write = 0
    collecting = False
    try:
        with db_connect() as conn:
            for table in ("goods", "shops"):
                row = conn.execute(
                    "SELECT COALESCE(MAX(last_seen),0) FROM {}".format(table)
                ).fetchone()
                recent_data_write = max(recent_data_write, int(row[0] or 0))
            latest = conn.execute(
                "SELECT started_at,finished_at,status FROM collection_runs "
                "ORDER BY id DESC LIMIT 1"
            ).fetchone()
            collecting = bool(latest and latest["status"] == "running")
            completed = conn.execute(
                "SELECT finished_at FROM collection_runs "
                "WHERE finished_at IS NOT NULL AND goods_collected>0 "
                "AND status IN ('success','partial') "
                "ORDER BY id DESC LIMIT ?",
                (limit + 1,),
            ).fetchall()
            completed = [int(row["finished_at"]) for row in completed]
            if completed:
                last_completed_run = completed[0]
            completed.reverse()
            for index in range(1, len(completed)):
                previous_at = completed[index - 1]
                updated_at = completed[index]
                names = [
                    row["name"]
                    for row in conn.execute(
                        "SELECT name FROM shops WHERE first_seen>? AND first_seen<=? "
                        "ORDER BY first_seen,name COLLATE NOCASE",
                        (previous_at, updated_at),
                    ).fetchall()
                ]
                updates.append({
                    "updated_at": updated_at,
                    "new_shop_count": len(names),
                    "new_shops": names,
                })
    except DB_ERRORS:
        pass
    updates.reverse()
    return {
        "recent_data_write": recent_data_write,
        "last_completed_run": last_completed_run,
        "collecting": collecting,
        "updates": updates[:limit],
    }


def build_dashboard(days=30):
    goods = latest_goods()
    prices = [item["price"] for item in goods if item["price"] > 0]
    shop_map = {}
    for item in goods:
        shop = shop_map.setdefault(item["shop_token"], {
            "token": item["shop_token"],
            "name": item["shop_name"],
            "count": 0,
            "in_stock": 0,
            "prices": [],
        })
        shop["count"] += 1
        shop["in_stock"] += 1 if item["stock"] > 0 else 0
        if item["price"] > 0:
            shop["prices"].append(item["price"])

    shops = []
    for shop in shop_map.values():
        shop_prices = shop.pop("prices")
        shop["average_price"] = round(sum(shop_prices) / len(shop_prices), 2) if shop_prices else 0
        shop["min_price"] = min(shop_prices) if shop_prices else 0
        shop["max_price"] = max(shop_prices) if shop_prices else 0
        shops.append(shop)
    shops.sort(key=lambda item: (-item["count"], item["average_price"]))

    last_collected = max(
        [item.get("snapshot_time") or 0 for item in goods] or [0]
    )
    update_summary = public_update_summary()
    recent_data_write = update_summary["recent_data_write"]
    last_completed_run = update_summary["last_completed_run"]

    return {
        "meta": {
            "generated_at": int(time.time()),
            "last_collected": last_collected,
            "recent_data_write": recent_data_write,
            "last_completed_run": last_completed_run,
            "last_update": (
                recent_data_write or last_completed_run or last_collected
            ),
            "collecting": update_summary["collecting"],
            "refresh_seconds": 30,
            "collection_interval": 600,
        },
        "stats": {
            "goods": len(goods),
            "shops": len(shops),
            "average_price": round(sum(prices) / len(prices), 2) if prices else 0,
            "median_price": round(statistics.median(prices), 2) if prices else 0,
            "in_stock": sum(1 for item in goods if item["stock"] > 0),
            "price_changed_24h": sum(
                1 for item in goods if item["price_changed_24h"]
            ),
            "cheap_goods": sum(1 for item in goods if 0 < item["price"] <= 10),
            "k12_goods": sum(1 for item in goods if item["focus"] == "K12"),
        },
        "goods": goods,
        "shops": shops,
        "updates": update_summary["updates"],
    }


def dashboard_data(days=30):
    days = max(1, min(int(days), 365))
    return cached_data(
        "dashboard:{}".format(days),
        lambda: build_dashboard(days),
    )


def goods_history_data(goods_key, days):
    def build():
        hour = "FLOOR(timestamp / 3600) * 3600" if is_mysql() else "(timestamp / 3600) * 3600"
        with db_connect() as conn:
            sql = (
                "SELECT {hour} AS timestamp,"
                "MIN(price) AS price, MIN(market_price) AS market_price,"
                "MAX(stock) AS stock, COUNT(*) AS sample_count "
                "FROM price_snapshots WHERE goods_key=? AND timestamp>=? "
                "AND price>0 AND stock>0 "
                "GROUP BY {hour} ORDER BY timestamp"
            ).format(hour=hour)
            rows = conn.execute(
                sql,
                (goods_key, int(time.time()) - days * 86400),
            ).fetchall()
        return {"data": [dict(row) for row in rows]}

    return cached_data(
        "goods-history:{}:{}".format(goods_key, days),
        build,
    )


def keyword_history_data(keyword, days):
    def build():
        goods_keys = keyword_goods_keys(keyword)
        if not goods_keys:
            return {"keyword": keyword, "goods_count": 0, "data": []}
        with db_connect() as conn:
            conn.execute(
                "CREATE TEMPORARY TABLE trend_goods "
                "(goods_key VARCHAR(191) PRIMARY KEY)"
            )
            conn.executemany(
                "INSERT OR IGNORE INTO trend_goods(goods_key) VALUES (?)",
                ((key,) for key in goods_keys),
            )
            hour = "FLOOR(p.timestamp / 3600) * 3600" if is_mysql() else "(p.timestamp / 3600) * 3600"
            sql = (
                "SELECT {hour} AS timestamp,"
                "MIN(p.price) AS price, MIN(p.market_price) AS market_price,"
                "MAX(p.stock) AS stock, COUNT(*) AS sample_count,"
                "COUNT(DISTINCT p.goods_key) AS goods_count "
                "FROM price_snapshots p JOIN trend_goods t ON t.goods_key=p.goods_key "
                "WHERE p.timestamp>=? AND p.price>0 AND p.stock>0 "
                "GROUP BY {hour} ORDER BY timestamp"
            ).format(hour=hour)
            rows = conn.execute(
                sql,
                (int(time.time()) - days * 86400,),
            ).fetchall()
        return {
            "keyword": keyword,
            "goods_count": len(goods_keys),
            "data": [dict(row) for row in rows],
        }

    return cached_data(
        "keyword-history:{}:{}".format(keyword.lower(), days),
        build,
    )


HTML = r'''<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="dark">
<title>GPT 账号价格监控</title>
<style>
:root{--bg:#090b13;--panel:#12162a;--panel2:#171d38;--line:#283154;--text:#edf2ff;--muted:#8d9abd;--blue:#66b8ff;--cyan:#55e0d2;--green:#72db9f;--orange:#ffb86b;--red:#ff7a90}
*{box-sizing:border-box}body{margin:0;background:radial-gradient(circle at 80% -20%,#182a57 0,transparent 34%),var(--bg);color:var(--text);font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC",sans-serif;min-height:100vh}
button,input,select{font:inherit}.shell{max-width:1460px;margin:auto;padding:0 24px 48px}.hero{padding:30px 0 20px;display:flex;justify-content:space-between;align-items:flex-end;gap:18px}.eyebrow{color:var(--cyan);font-size:12px;letter-spacing:.16em;text-transform:uppercase}.hero h1{font-size:30px;margin:6px 0 7px}.hero p{margin:0;color:var(--muted)}
.stats{display:grid;grid-template-columns:repeat(8,minmax(110px,1fr));gap:12px}.stat{background:linear-gradient(145deg,var(--panel2),var(--panel));border:1px solid var(--line);border-radius:14px;padding:16px}.stat strong{font-size:24px;display:block;color:var(--blue)}.stat span{font-size:12px;color:var(--muted)}
.layout{display:grid;grid-template-columns:minmax(0,2fr) minmax(300px,1fr);gap:16px;margin-top:16px}.panel{background:rgba(18,22,42,.94);border:1px solid var(--line);border-radius:15px;padding:18px}.panel h2{font-size:16px;margin:0}.chart-panel{position:relative;overflow:hidden;background:linear-gradient(145deg,rgba(20,26,51,.98),rgba(13,17,34,.98));box-shadow:0 18px 48px rgba(0,0,0,.18)}.chart-panel:before{content:"";position:absolute;right:-90px;top:-120px;width:280px;height:280px;border-radius:50%;background:radial-gradient(circle,rgba(73,145,255,.14),transparent 68%);pointer-events:none}.chart-title{position:relative;display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:14px}.chart-period{color:#9fb4e1;font:600 10px/1 ui-monospace,"SFMono-Regular",Consolas,monospace;letter-spacing:.12em;border:1px solid rgba(102,184,255,.24);border-radius:999px;padding:6px 9px;background:rgba(33,57,98,.25)}.chart-controls{position:relative;display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:10px}.chart-controls .field{width:min(100%,460px)}.chart-help{color:#7584a8;font-size:11px;white-space:nowrap}.chart-meta{position:relative;min-height:46px;color:var(--muted);font-size:12px;margin:0 2px 8px;display:flex;align-items:baseline;gap:9px;flex-wrap:wrap}.chart-meta .quote-price{font-size:24px;font-weight:750;color:var(--text);font-variant-numeric:tabular-nums}.chart-meta .quote-change{font-weight:700}.chart-meta .quote-change.up{color:#ff7a90}.chart-meta .quote-change.down{color:#55dba6}.chart-meta .quote-change.flat{color:#a8b2cc}.chart-meta .quote-note{color:#9aa8ca}.chart-wrap{position:relative;height:300px;overflow:hidden;isolation:isolate;border:1px solid rgba(87,111,164,.32);border-radius:14px;background:radial-gradient(circle at 78% 8%,rgba(68,133,255,.12),transparent 30%),linear-gradient(180deg,rgba(10,16,34,.92),rgba(9,13,27,.98));box-shadow:inset 0 1px 0 rgba(255,255,255,.035),inset 0 -24px 50px rgba(3,7,18,.18)}.trend-canvas{position:relative;z-index:1;display:block;width:100%;height:100%;outline:none;touch-action:pan-y}.trend-canvas:focus-visible{box-shadow:inset 0 0 0 2px rgba(102,184,255,.72);border-radius:13px}.chart-tooltip{position:absolute;z-index:3;min-width:190px;max-width:240px;padding:10px 12px;border:1px solid rgba(113,153,225,.42);border-radius:11px;background:rgba(10,15,30,.94);box-shadow:0 14px 32px rgba(0,0,0,.38),inset 0 1px 0 rgba(255,255,255,.05);backdrop-filter:blur(12px);color:var(--text);font-size:11px;line-height:1.55;font-variant-numeric:tabular-nums;pointer-events:none;opacity:0;transform:translate(-50%,calc(-100% - 13px));transition:opacity .14s ease}.chart-tooltip.visible{opacity:1}.chart-tooltip time{display:block;color:#91a1c6;margin-bottom:3px}.chart-tooltip strong{display:block;color:#f6f8ff;font-size:16px;margin-bottom:2px}.chart-tooltip .move-up{color:#ff8297}.chart-tooltip .move-down{color:#5ae0aa}.chart-tooltip .move-flat{color:#a8b2cc}.chart-tooltip .sample{color:#91a1c6;margin-top:3px}.chart-empty{height:100%;display:grid;place-items:center;color:var(--muted);text-align:center;line-height:1.8;padding:24px}.chart-loading:after{content:"";width:92px;height:2px;margin:10px auto 0;border-radius:999px;background:linear-gradient(90deg,transparent,var(--blue),transparent);animation:chart-pulse 1.4s ease-in-out infinite}.chart-retry{min-height:40px;margin-top:10px;padding:8px 16px;border:1px solid #416aa3;border-radius:9px;background:#172846;color:#ddebff;cursor:pointer}.chart-retry:hover{border-color:var(--blue);background:#1d3155}.chart-retry:focus-visible{outline:2px solid var(--blue);outline-offset:2px}.legend{position:relative;display:flex;align-items:center;gap:14px;flex-wrap:wrap;color:#8796b9;font-size:11px;margin-top:10px}.legend-item{display:inline-flex;align-items:center;gap:6px;color:#a4b0cc}.dot{width:8px;height:8px;display:inline-block;background:currentColor}.dot.up{color:#ff7a90;border-radius:50%}.dot.down{color:#55dba6;border-radius:1px;transform:rotate(45deg)}.dot.flat{color:#9aa6c5;height:2px;border-radius:999px}.legend-note{margin-left:auto}.chart-sr-summary{position:absolute;width:1px;height:1px;padding:0;margin:-1px;overflow:hidden;clip:rect(0,0,0,0);white-space:nowrap;border:0}@keyframes chart-pulse{0%,100%{opacity:.35;transform:scaleX(.72)}50%{opacity:1;transform:scaleX(1)}}
.table-wrap{overflow:auto;max-height:278px}table{width:100%;border-collapse:collapse;font-size:12px}th,td{text-align:left;padding:9px 7px;border-bottom:1px solid #222a48;white-space:nowrap}th{color:var(--muted);position:sticky;top:0;background:var(--panel)}td:nth-child(n+2){text-align:right}
.alert-head{display:flex;align-items:center;justify-content:space-between;gap:10px;margin-bottom:7px}.alert-head h2{margin:0}.alert-head .field{width:138px;padding:8px 10px;font-size:12px}.alert-meta{min-height:20px;color:var(--muted);font-size:11px;margin-bottom:7px}.alert-list{height:287px;overflow:auto;display:flex;flex-direction:column;gap:7px;padding-right:3px}.alert-item{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:center;padding:10px 11px;border:1px solid #2a355c;border-radius:10px;background:linear-gradient(135deg,#171d38,#101426);color:var(--text);text-decoration:none}.alert-item:hover{border-color:#ff667a;background:#1a203b}.alert-copy{min-width:0}.alert-title{font-size:12px;font-weight:700;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.alert-sub{display:flex;align-items:center;gap:6px;color:var(--muted);font-size:10px;margin-top:5px;white-space:nowrap;overflow:hidden}.alert-kind{flex:0 0 auto;color:#ff9aaa;border:1px solid #71384a;border-radius:999px;padding:1px 5px}.alert-shop{overflow:hidden;text-overflow:ellipsis}.alert-quote{text-align:right}.alert-price{font-size:17px;font-weight:800;color:var(--cyan)}.alert-drop{font-size:10px;font-weight:700;color:#36d399;margin-top:4px}.alert-empty{height:100%;display:grid;place-items:center;text-align:center;color:var(--muted);font-size:12px;padding:25px;border:1px dashed var(--line);border-radius:10px}
.filters{margin-top:16px;display:grid;grid-template-columns:minmax(240px,2fr) repeat(6,minmax(115px,1fr));gap:10px}.field{background:#0e1223;border:1px solid var(--line);color:var(--text);border-radius:10px;padding:11px 12px;min-width:0}.field:focus{outline:2px solid rgba(102,184,255,.25);border-color:var(--blue)}
.result-bar{display:flex;justify-content:space-between;align-items:center;margin:20px 2px 12px;color:var(--muted);font-size:13px}.result-bar strong{color:var(--text)}.status-ok{color:var(--green)}.status-error{color:var(--red)}.live-status{min-width:190px;text-align:right;color:var(--green);font-size:12px;line-height:1.7}.live-status.warn{color:var(--orange)}.live-status.bad{color:var(--red)}.focus-tag{display:inline-block;font-size:10px;border:1px solid #3a5a91;color:var(--blue);border-radius:999px;padding:2px 7px;margin-top:10px}.flash-tag{display:inline-block;font-size:10px;font-weight:750;border:1px solid #ff667a;color:#ff8b9b;background:#401e2a;border-radius:999px;padding:2px 7px;margin:10px 0 0 6px;box-shadow:0 0 16px rgba(255,102,122,.18)}
.grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:13px}.product{display:flex;flex-direction:column;min-height:202px;padding:16px;background:linear-gradient(150deg,#171d38,#101426);border:1px solid var(--line);border-radius:14px;text-decoration:none;color:inherit;transition:.18s transform,.18s border-color,.18s box-shadow}.product:hover{transform:translateY(-3px);border-color:#4771ad;box-shadow:0 12px 28px rgba(0,0,0,.23)}.product-name{font-size:15px;font-weight:650;line-height:1.5;display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden}.shop{color:var(--muted);font-size:12px;margin-top:7px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.price-row{margin-top:auto;padding-top:15px;display:flex;align-items:flex-end;justify-content:space-between;gap:8px}.price{font-size:23px;font-weight:750;color:var(--cyan)}.market{font-size:11px;text-decoration:line-through;color:#68728e}.badge{font-size:11px;padding:4px 8px;border-radius:999px;background:#163b31;color:var(--green)}.badge.out{background:#3a2028;color:#ff9cad}.discount{font-size:11px;color:var(--orange);margin-top:4px}.price-move{font-size:11px;font-weight:700;margin-top:5px}.price-move.up{color:#ff667a}.price-move.down{color:#36d399}.price-move.flat{color:#9aa6c5}.price-range{font-size:10px;color:#7582a3;margin-top:3px}
.empty{grid-column:1/-1;padding:70px;text-align:center;color:var(--muted);border:1px dashed var(--line);border-radius:14px}.more{display:block;margin:18px auto 0;padding:11px 22px;border-radius:10px;background:var(--panel2);border:1px solid var(--line);color:var(--text);cursor:pointer}.more[hidden]{display:none}.footer{text-align:center;color:#6f7b98;font-size:12px;margin-top:34px;padding:22px 14px 0;border-top:1px solid #202846;line-height:1.8}.footer-status{color:#8592b2;margin-bottom:8px}.disclaimer{max-width:1120px;margin:0 auto;color:#687590}.disclaimer strong{color:#8b98b8}
.run-trigger{position:fixed;left:0;top:44%;z-index:65;border:1px solid #3a5687;border-left:0;border-radius:0 12px 12px 0;background:#172344;color:var(--cyan);padding:14px 9px;cursor:pointer;box-shadow:0 8px 28px rgba(0,0,0,.35);writing-mode:vertical-rl;letter-spacing:.12em}.run-trigger:hover{background:#20315e}.drawer-overlay{position:fixed;inset:0;z-index:70;background:rgba(2,5,12,.7);opacity:0;pointer-events:none;transition:opacity .2s}.run-drawer{position:fixed;left:0;top:0;bottom:0;z-index:75;width:min(680px,94vw);background:#0d1120;border-right:1px solid var(--line);box-shadow:18px 0 60px rgba(0,0,0,.45);transform:translateX(-102%);transition:transform .24s ease;display:flex;flex-direction:column}.drawer-open .drawer-overlay{opacity:1;pointer-events:auto}.drawer-open .run-drawer{transform:translateX(0)}.drawer-head{padding:22px 24px 16px;border-bottom:1px solid var(--line);display:flex;align-items:flex-start;justify-content:space-between;gap:18px}.drawer-head h2{font-size:20px;margin:0 0 6px}.drawer-head p{margin:0;color:var(--muted);font-size:12px}.drawer-close{width:34px;height:34px;border:1px solid var(--line);border-radius:9px;background:var(--panel2);color:var(--text);cursor:pointer}.run-summary{padding:15px 24px;color:var(--muted);font-size:12px;border-bottom:1px solid #1c2440;line-height:1.8}.run-summary strong{color:var(--cyan)}.run-table-wrap{overflow:auto;flex:1}.run-table{min-width:580px}.run-table th,.run-table td{text-align:left;padding:13px 10px;vertical-align:top}.run-table th:first-child,.run-table td:first-child{padding-left:24px}.run-table th:last-child,.run-table td:last-child{padding-right:24px;text-align:right}.run-table th{top:0;background:#0d1120;z-index:2}.run-main{font-weight:650;color:var(--text)}.run-sub{color:var(--muted);font-size:11px;margin-top:4px}.run-empty{padding:60px 24px;text-align:center;color:var(--muted)}.shop-chip{display:inline-block;margin:2px 5px 2px 0;padding:4px 8px;border:1px solid #34466f;border-radius:999px;background:#151f38;color:var(--text);font-size:11px}.no-new-shop{color:var(--muted);font-size:11px}
@media(max-width:1100px){.grid{grid-template-columns:repeat(3,1fr)}.stats{grid-template-columns:repeat(4,1fr)}.filters{grid-template-columns:repeat(3,1fr)}.filters .search{grid-column:span 2}}
@media(max-width:780px){.shell{padding:0 14px 36px}.hero{align-items:flex-start}.hero h1{font-size:24px}.stats{grid-template-columns:repeat(2,1fr)}.layout{grid-template-columns:1fr}.filters{grid-template-columns:1fr 1fr}.filters .search{grid-column:1/-1}.grid{grid-template-columns:1fr 1fr}.chart-wrap{height:280px}}
@media(max-width:500px){.grid{grid-template-columns:1fr}.stats{grid-template-columns:1fr 1fr}.filters{grid-template-columns:1fr}.filters .search{grid-column:auto}.chart-controls{align-items:stretch;flex-direction:column}.chart-controls .field{width:100%}.chart-help{white-space:normal}.chart-meta .quote-note{flex-basis:100%;line-height:1.55}.chart-wrap{height:260px}.legend{gap:10px}.legend-note{width:100%;margin-left:0;line-height:1.55}.hero{flex-direction:column}}
@media(prefers-reduced-motion:reduce){.chart-loading:after{animation:none}.chart-tooltip{transition:none}}
</style>
</head>
<body>
<button class="run-trigger" id="runOpen" aria-controls="runDrawer" aria-expanded="false">更新动态</button>
<div class="drawer-overlay" id="runOverlay"></div>
<aside class="run-drawer" id="runDrawer" aria-label="数据更新动态" aria-hidden="true">
  <header class="drawer-head"><div><h2>数据更新动态</h2><p>展示最新数据写入、最近完整轮次和每轮新增店铺名称</p></div><button class="drawer-close" id="runClose" aria-label="关闭">×</button></header>
  <div class="run-summary" id="runSummary"></div>
  <div class="run-table-wrap">
    <table class="run-table"><thead><tr><th>更新时间</th><th>本次新增店铺</th><th>新增</th></tr></thead><tbody id="runRows"></tbody></table><div class="run-empty" id="runEmpty" hidden>暂无更新动态</div>
  </div>
</aside>
<main class="shell">
  <header class="hero"><div><div class="eyebrow">Live Market Monitor</div><h1>GPT 账号价格监控</h1></div></header>
  <section class="stats" id="stats"></section>
  <section class="layout">
    <div class="panel chart-panel"><div class="chart-title"><h2>品类价格涨跌</h2><span class="chart-period">最近 30 天</span></div><div class="chart-controls"><select class="field" id="trendKeyword" aria-label="选择价格走势品类"><option value="K12">K12</option><option value="PLUS">PLUS</option><option value="PRO">PRO</option><option value="TEAM">TEAM</option><option value="API">API</option><option value="GPT">GPT</option><option value="CODEX">CODEX</option><option value="OPENAI">OPENAI</option></select><span class="chart-help">移动、触摸或使用方向键查看每小时价格</span></div><div class="chart-meta" id="trendMeta" aria-live="polite"></div><div class="chart-wrap" id="chart"></div><div class="legend" aria-label="走势图图例"><span class="legend-item"><i class="dot up"></i>上涨</span><span class="legend-item"><i class="dot down"></i>下跌</span><span class="legend-item"><i class="dot flat"></i>持平</span><span class="legend-note">仅统计有库存商品，每 10 分钟采集并按小时最低价汇总</span></div></div>
    <div class="panel"><div class="alert-head"><h2>突发低价展示区</h2><select class="field" id="alertCategory" aria-label="筛选突发低价类别"><option value="">全部类别</option><option value="K12">K12</option><option value="PLUS">PLUS</option><option value="PRO">PRO</option><option value="TEAM">TEAM</option><option value="API">API</option><option value="GPT">GPT</option><option value="CODEX">CODEX</option><option value="OPENAI">OPENAI</option></select></div><div class="alert-meta" id="alertMeta">正在加载当前有效低价…</div><div class="alert-list" id="alertRows"><div class="alert-empty">正在筛选有库存的突发低价商品…</div></div></div>
  </section>
  <section class="filters" aria-label="商品筛选">
    <input class="field search" id="query" placeholder="搜索商品关键词，如 Plus、成品号、代充…">
    <select class="field" id="shop"><option value="">全部店铺</option></select>
    <input class="field" id="minPrice" type="number" min="0" step="1" placeholder="最低价格">
    <input class="field" id="maxPrice" type="number" min="0" step="1" placeholder="最高价格">
    <select class="field" id="stock"><option value="all">全部库存</option><option value="yes">仅看有货</option><option value="no">仅看缺货</option></select>
    <select class="field" id="priceMove"><option value="all">全部价格变化</option><option value="sudden">⚡ 突发低价</option><option value="changed">24小时有变价</option><option value="up">24小时涨价</option><option value="down">24小时降价</option></select>
    <select class="field" id="focus"><option value="">重点类型：全部</option><option value="LOW">低价 ≤¥10</option><option value="K12">K12</option><option value="PLUS">PLUS</option><option value="GPT">GPT</option></select>
    <select class="field" id="sort"><option value="priority">有货和低价优先</option><option value="price-change">24小时波动优先</option><option value="price-asc">价格从低到高</option><option value="price-desc">价格从高到低</option><option value="updated">最近更新</option><option value="name">商品名称</option></select>
  </section>
  <div class="result-bar"><span>找到 <strong id="resultCount">…</strong> 件 GPT 账号商品</span><span id="status"></span></div>
  <section class="grid" id="grid"><div class="empty">正在加载商品数据…</div></section><button class="more" id="more" hidden>加载更多</button>
  <footer class="footer"><div class="disclaimer"><strong>免责声明：</strong>本站仅对公开可访问的商品信息进行自动汇总与价格趋势展示，仅供信息参考，不构成购买、投资、交易或服务承诺；本站不销售商品，也不代表或隶属于相关平台及店铺。商品名称、价格、库存和链接以来源页面实时信息为准，本站不保证其完整性、准确性或持续可用性。禁止未经授权的批量抓取、镜像、转售、商业化利用，或将数据用于欺诈、侵权、绕过平台规则及其他违法违规活动。因第三方商品或使用本站信息产生的交易与损失，由使用者自行承担。</div></footer>
</main>
<script id="initial-data" type="application/json">__INITIAL_DATA__</script>
<script>
'use strict';
const apiBase=location.pathname.indexOf('/gpt')===0?'/gpt/':'/';
const apiToken=__API_TOKEN__;
const apiFetch=(url,options={})=>{const headers=new Headers(options.headers||{});headers.set('X-GPT-Token',apiToken);return fetch(url,{...options,headers,credentials:'same-origin'});};
let dashboard=JSON.parse(document.getElementById('initial-data').textContent),filtered=[],visible=24,trendRequestId=0,trendChartState=null,trendResizeObserver=null;
const $=id=>document.getElementById(id);
const esc=value=>String(value==null?'':value).replace(/[&<>"']/g,ch=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
const money=value=>'¥'+Number(value||0).toLocaleString('zh-CN',{maximumFractionDigits:2});
const dateTime=ts=>ts?new Date(ts*1000).toLocaleString('zh-CN',{hour12:false}):'暂无';
function setRunDrawer(open){document.body.classList.toggle('drawer-open',open);$('runOpen').setAttribute('aria-expanded',String(open));$('runDrawer').setAttribute('aria-hidden',String(!open))}

function renderStats(){const s=dashboard.stats;$('stats').innerHTML=[['GPT商品',s.goods],['覆盖店铺',s.shops],['24h变价',s.price_changed_24h||0],['K12低价',s.k12_goods],['≤¥10低价',s.cheap_goods],['平均价格',money(s.average_price)],['中位价格',money(s.median_price)],['当前有货',s.in_stock]].map(x=>`<div class="stat"><strong>${esc(x[1])}</strong><span>${x[0]}</span></div>`).join('')}
const ALERT_CATEGORIES=['K12','PLUS','PRO','TEAM','API','GPT','CODEX','OPENAI'];
function alertCategories(g){
  const text=String(g.name||'').toUpperCase(),categories=[];
  if(text.includes('K12'))categories.push('K12');
  if(text.includes('PLUS'))categories.push('PLUS');
  if(/(^|[^A-Z])PRO([^A-Z]|$)/.test(text))categories.push('PRO');
  if(text.includes('TEAM'))categories.push('TEAM');
  if(/(^|[^A-Z])API([^A-Z]|$)/.test(text))categories.push('API');
  if(text.includes('CODEX'))categories.push('CODEX');
  if(text.includes('OPENAI'))categories.push('OPENAI');
  if(text.includes('GPT')||text.includes('CHATGPT')||!categories.length)categories.push('GPT');
  return [...new Set(categories)];
}
function renderAlerts(){
  const selector=$('alertCategory'),selected=selector.value;
  const alerts=dashboard.goods.filter(g=>g.sudden_low&&Number(g.stock)>0&&Number(g.price)>0).sort((a,b)=>a.price-b.price||Number(b.alert_drop_percent||0)-Number(a.alert_drop_percent||0)||(b.snapshot_time||0)-(a.snapshot_time||0));
  const counts=Object.fromEntries(ALERT_CATEGORIES.map(category=>[category,alerts.filter(g=>alertCategories(g).includes(category)).length]));
  selector.innerHTML='<option value="">全部类别（'+alerts.length+'）</option>'+ALERT_CATEGORIES.map(category=>`<option value="${category}">${category}（${counts[category]}）</option>`).join('');
  selector.value=ALERT_CATEGORIES.includes(selected)?selected:'';
  const matched=alerts.filter(g=>!selector.value||alertCategories(g).includes(selector.value)),visible=matched.slice(0,20);
  $('alertMeta').textContent=`${selector.value||'全部类别'} · ${matched.length} 条当前有库存低价 · 缺货后自动补位`;
  $('alertRows').innerHTML=visible.length?visible.map(g=>{const categories=alertCategories(g),drop=Number(g.alert_drop_percent||0);return `<a class="alert-item" href="${esc(g.link)}" target="_blank" rel="noopener noreferrer"><div class="alert-copy"><div class="alert-title" title="${esc(g.name)}">${esc(g.name)}</div><div class="alert-sub"><span class="alert-kind">${esc(categories[0])}</span><span class="alert-shop">${esc(g.shop_name)}</span><span>库存 ${Number(g.stock)}</span></div></div><div class="alert-quote"><div class="alert-price">${money(g.price)}</div><div class="alert-drop">${drop>0?'↓ '+drop.toFixed(2)+'%':'已确认低价'}</div></div></a>`}).join(''):'<div class="alert-empty">该类别暂时没有仍有库存的突发低价商品。<br>发现新低价后会自动显示。</div>';
}
function renderShops(){
  const selected=$('shop').value;
  $('shop').innerHTML='<option value="">全部店铺</option>'+dashboard.shops.map(s=>`<option value="${esc(s.token)}">${esc(s.name)}（${s.count}）</option>`).join('');
  if(dashboard.shops.some(s=>s.token===selected))$('shop').value=selected;
  renderAlerts();
}
function renderRuns(){
  const runs=dashboard.runs||[],candidates=dashboard.candidates||[],collections=runs.filter(r=>r.type==='collection').length,discoveries=runs.filter(r=>r.type==='discovery').length,pending=candidates.filter(c=>c.status==='pending'||c.status==='retry').length,verified=candidates.filter(c=>c.status==='verified').length;
  $('runSummary').innerHTML=`当前展示 <strong>${runs.length}</strong> 轮：采集 ${collections}，发现 ${discoveries}；候选 <strong>${candidates.length}</strong> 家，待验证 ${pending}，已确认 ${verified}。`;
  $('runEmpty').hidden=runs.length>0;$('runRows').innerHTML=runs.map(r=>{
    const collection=r.type==='collection',kind=collection?'商品采集':'店铺发现';
    const coverage=collection?`${r.shops_checked||0} 家店铺`:`${r.queries_run||0} 次搜索`;
    const result=collection?`${r.goods_collected||0} 件商品`:`新增 ${r.shops_verified||0} / 已知 ${r.known_shops||0}`;
    const clues=collection?`店铺 ${r.candidates_found||0} · 商品链接 ${r.item_links_found||0}`:`候选 ${r.candidates_found||0} · 商品链接 ${r.item_links||0}`;
    const statusLabel={success:'正常',partial:'部分异常',failed:'失败',running:'运行中',skipped:'冷却等待',interrupted:'已中止'}[r.status]||r.status;
    return `<tr title="${esc(r.message||'')}\"><td><div class="run-main">${dateTime(r.started_at)}</div><div class="run-sub">完成 ${dateTime(r.finished_at)}</div></td><td><div class="run-kind">${kind}</div><div class="run-sub"><span class="run-status ${esc(r.status)}">${esc(statusLabel)}</span></div></td><td><div class="run-main">${coverage}</div><div class="run-sub">${collection?'并发限速采集':`关键词 ${r.recursive_names||0}`}</div></td><td><div class="run-main">${result}</div><div class="run-sub">${esc(r.message||'')}</div></td><td>${clues}</td><td><div class="run-main">${duration(r.duration)}</div><div class="run-sub">错误 ${r.error_count||0}</div></td></tr>`;
  }).join('');
}
function renderCandidates(){
  const rows=dashboard.candidates||[];$('candidateEmpty').hidden=rows.length>0;
  const labels={pending:'待验证',retry:'待重试',verified:'已确认 GPT',not_gpt:'当前无 GPT'};
  $('candidateRows').innerHTML=rows.map(c=>`<tr><td><div class="run-main">${esc(c.token)}</div><div class="run-sub">首次 ${dateTime(c.first_seen)}</div></td><td><div class="run-kind">${esc(c.source)}</div><div class="run-sub" title="${esc(c.keyword||'')}">${esc(c.keyword||'—')}</div></td><td><span class="candidate-status ${esc(c.status)}">${esc(labels[c.status]||c.status)}</span></td><td>${Number(c.attempts||0)} 次</td><td>${dateTime(c.last_seen)}</td><td><div class="run-sub" title="${esc(c.last_error||'')}">${esc(c.last_error||'—')}</div></td></tr>`).join('');
}
function renderUpdates(){
  const updates=dashboard.updates||[],dataWrite=dashboard.meta.recent_data_write||dashboard.meta.last_update||dashboard.meta.last_collected||0,lastCompleted=dashboard.meta.last_completed_run||0;
  $('runSummary').innerHTML=`最新数据写入：<strong>${dateTime(dataWrite)}</strong><br>最近完整轮次：<strong>${dateTime(lastCompleted)}</strong> · 下表按完整轮次展示新增店铺；页面最多约 30 秒后显示新数据。`;
  $('runEmpty').hidden=updates.length>0;
  $('runRows').innerHTML=updates.map(update=>{
    const names=update.new_shops||[],shops=names.length?names.map(name=>`<span class="shop-chip">${esc(name)}</span>`).join(''):'<span class="no-new-shop">本次没有新增店铺</span>';
    return `<tr><td><div class="run-main">${dateTime(update.updated_at)}</div></td><td>${shops}</td><td><strong>${Number(update.new_shop_count||0)}</strong></td></tr>`;
  }).join('');
}
async function renderTrend(){
  const keyword=$('trendKeyword').value.trim(),box=$('chart'),requestId=++trendRequestId;
  disposeTrendChart();
  $('trendMeta').textContent=`${keyword||'全部 GPT 品类'}：正在汇总匹配商品…`;
  box.innerHTML='<div class="chart-empty chart-loading">正在加载品类价格走势…</div>';
  try{
    const response=await apiFetch(`${apiBase}api/price_history?keyword=${encodeURIComponent(keyword)}&days=30`);
    if(!response.ok)throw new Error('HTTP '+response.status);
    const payload=await response.json();if(requestId!==trendRequestId)return;
    $('trendMeta').textContent=`${keyword||'全部 GPT 品类'}：${payload.goods_count||0} 个匹配商品 · 按小时汇总最低价`;
    renderCategoryTrend(payload.data||[],keyword,payload.goods_count||0);
  }catch(error){if(requestId===trendRequestId){$('trendMeta').textContent='品类走势暂时无法加载';box.innerHTML='<div class="chart-empty" role="alert"><div>价格走势加载失败，页面稍后会自动重试。<br><button class="chart-retry" type="button">立即重试</button></div></div>';box.querySelector('.chart-retry').addEventListener('click',renderTrend);}console.error(error)}
}
function disposeTrendChart(){
  if(trendResizeObserver){trendResizeObserver.disconnect();trendResizeObserver=null}
  if(trendChartState&&trendChartState.resizeFrame)cancelAnimationFrame(trendChartState.resizeFrame);
  trendChartState=null;
}
function nearestTrendIndex(points,target){
  let low=0,high=points.length-1;
  while(low<high){const middle=Math.floor((low+high)/2);if(Number(points[middle].timestamp)<target)low=middle+1;else high=middle}
  if(low>0&&Math.abs(Number(points[low-1].timestamp)-target)<=Math.abs(Number(points[low].timestamp)-target))return low-1;
  return low;
}
function chartTime(timestamp,compact=false){
  const options=compact?{month:'2-digit',day:'2-digit',hour:'2-digit',hour12:false}:{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false};
  return new Date(Number(timestamp)*1000).toLocaleString('zh-CN',options).replaceAll('/','-');
}
function signedMoney(value){const number=Number(value||0);return `${number>0?'+':number<0?'-':''}${money(Math.abs(number))}`}
function signedPercent(value){const number=Number(value||0);return `${number>0?'+':''}${number.toFixed(2)}%`}
function roundedPath(ctx,x,y,width,height,radius){
  const r=Math.min(radius,width/2,height/2);ctx.beginPath();ctx.moveTo(x+r,y);ctx.arcTo(x+width,y,x+width,y+height,r);ctx.arcTo(x+width,y+height,x,y+height,r);ctx.arcTo(x,y+height,x,y,r);ctx.arcTo(x,y,x+width,y,r);ctx.closePath();
}
function updateTrendTooltip(state){
  const {tooltip,points,coords,hoverIndex}=state;
  if(!Number.isInteger(hoverIndex)||!coords[hoverIndex]){tooltip.classList.remove('visible');tooltip.setAttribute('aria-hidden','true');return}
  const point=points[hoverIndex],previous=hoverIndex?points[hoverIndex-1]:point,current=Number(point.price),before=Number(previous.price),change=current-before,percent=before?change/before*100:0,direction=change>0?'up':change<0?'down':'flat',label=hoverIndex?(change>0?'上涨':change<0?'下跌':'持平'):'首个样本',position=coords[hoverIndex];
  tooltip.innerHTML=`<time>${chartTime(point.timestamp)}</time><strong>最低 ${money(current)}</strong><div class="move-${direction}">${label}${hoverIndex?' '+signedMoney(change)+'（'+signedPercent(percent)+'）':''}</div><div class="sample">有库存样本 ${Number(point.goods_count||state.goodsCount||1)} 个</div>`;
  tooltip.style.left=`${Math.max(110,Math.min(state.width-110,position.x))}px`;tooltip.style.top=`${Math.max(82,position.y)}px`;tooltip.classList.add('visible');tooltip.setAttribute('aria-hidden','false');
}
function drawTrendChart(state){
  if(trendChartState!==state)return;
  const {canvas,points}=state,rect=canvas.getBoundingClientRect(),width=Math.max(1,rect.width),height=Math.max(1,rect.height),dpr=Math.min(2,window.devicePixelRatio||1),pixelWidth=Math.round(width*dpr),pixelHeight=Math.round(height*dpr);
  if(canvas.width!==pixelWidth||canvas.height!==pixelHeight){canvas.width=pixelWidth;canvas.height=pixelHeight}
  const ctx=canvas.getContext('2d');ctx.setTransform(dpr,0,0,dpr,0,0);ctx.clearRect(0,0,width,height);
  const padding={left:width<520?48:60,right:16,top:20,bottom:38},plotWidth=Math.max(1,width-padding.left-padding.right),plotHeight=Math.max(1,height-padding.top-padding.bottom),timestamps=points.map(point=>Number(point.timestamp)),values=points.map(point=>Number(point.price)),start=timestamps[0],end=timestamps[timestamps.length-1],timeSpan=Math.max(1,end-start),rawMin=Math.min(...values),rawMax=Math.max(...values),pricePad=Math.max(.5,(rawMax-rawMin)*.16,rawMax===rawMin?rawMax*.04:0),min=Math.max(0,rawMin-pricePad),max=rawMax+pricePad,priceSpan=Math.max(1,max-min),xValue=timestamp=>padding.left+plotWidth*((timestamp-start)/timeSpan),yValue=value=>padding.top+plotHeight*(1-(value-min)/priceSpan),coords=points.map((point,index)=>({x:xValue(timestamps[index]),y:yValue(values[index])}));
  state.width=width;state.height=height;state.coords=coords;state.plot={left:padding.left,right:width-padding.right,top:padding.top,bottom:height-padding.bottom,start,end};

  ctx.save();ctx.font='10px ui-monospace, "SFMono-Regular", Consolas, monospace';ctx.textBaseline='middle';ctx.lineWidth=1;
  for(let index=0;index<5;index++){const ratio=index/4,y=padding.top+plotHeight*ratio,value=max-priceSpan*ratio;ctx.setLineDash(index===4?[]:[2,6]);ctx.strokeStyle=index===4?'rgba(111,132,180,.28)':'rgba(83,104,153,.18)';ctx.beginPath();ctx.moveTo(padding.left,y+.5);ctx.lineTo(width-padding.right,y+.5);ctx.stroke();ctx.fillStyle='#7e8caf';ctx.textAlign='right';ctx.fillText(money(value),padding.left-8,y)}
  ctx.setLineDash([]);const xTickCount=width<520?3:4;ctx.textAlign='center';ctx.textBaseline='alphabetic';ctx.fillStyle='#7e8caf';for(let index=0;index<xTickCount;index++){const ratio=index/(xTickCount-1),timestamp=start+timeSpan*ratio,x=padding.left+plotWidth*ratio;ctx.fillText(chartTime(timestamp,true),x,height-12)}ctx.restore();

  const area=ctx.createLinearGradient(0,padding.top,0,height-padding.bottom);area.addColorStop(0,'rgba(75,145,255,.25)');area.addColorStop(.55,'rgba(73,177,224,.10)');area.addColorStop(1,'rgba(73,177,224,.012)');ctx.beginPath();ctx.moveTo(coords[0].x,height-padding.bottom);coords.forEach(point=>ctx.lineTo(point.x,point.y));ctx.lineTo(coords[coords.length-1].x,height-padding.bottom);ctx.closePath();ctx.fillStyle=area;ctx.fill();

  ctx.save();ctx.beginPath();ctx.moveTo(coords[0].x,coords[0].y);for(let index=1;index<coords.length;index++)ctx.lineTo(coords[index].x,coords[index].y);ctx.lineCap='round';ctx.lineJoin='round';ctx.strokeStyle='rgba(91,176,255,.22)';ctx.lineWidth=8;ctx.shadowColor='rgba(67,153,255,.20)';ctx.shadowBlur=12;ctx.stroke();ctx.restore();
  for(let index=1;index<coords.length;index++){const before=values[index-1],current=values[index];ctx.beginPath();ctx.moveTo(coords[index-1].x,coords[index-1].y);ctx.lineTo(coords[index].x,coords[index].y);ctx.strokeStyle=current>before?'#ff7189':current<before?'#4ed6a0':'#91a0bd';ctx.lineWidth=2.6;ctx.lineCap='round';ctx.stroke()}

  const lowIndex=values.indexOf(rawMin),highIndex=values.indexOf(rawMax),extremes=lowIndex===highIndex?[{index:lowIndex,label:'当前'}]:[{index:highIndex,label:'高'},{index:lowIndex,label:'低'}];ctx.font='600 10px ui-monospace, "SFMono-Regular", Consolas, monospace';ctx.textBaseline='middle';extremes.forEach(({index,label})=>{const point=coords[index],text=`${label} ${money(values[index])}`,textWidth=ctx.measureText(text).width+14,boxX=Math.max(padding.left,Math.min(width-padding.right-textWidth,point.x-textWidth/2)),boxY=point.y<48?point.y+10:point.y-27;roundedPath(ctx,boxX,boxY,textWidth,20,7);ctx.fillStyle='rgba(18,28,52,.88)';ctx.fill();ctx.strokeStyle='rgba(112,145,205,.35)';ctx.lineWidth=1;ctx.stroke();ctx.fillStyle='#c8d4ee';ctx.textAlign='center';ctx.fillText(text,boxX+textWidth/2,boxY+10)});

  const lastPoint=coords[coords.length-1];ctx.beginPath();ctx.arc(lastPoint.x,lastPoint.y,7,0,Math.PI*2);ctx.fillStyle='rgba(102,184,255,.15)';ctx.fill();ctx.beginPath();ctx.arc(lastPoint.x,lastPoint.y,3.5,0,Math.PI*2);ctx.fillStyle='#d9efff';ctx.fill();ctx.strokeStyle='#5ab5ff';ctx.lineWidth=2;ctx.stroke();
  if(Number.isInteger(state.hoverIndex)&&coords[state.hoverIndex]){const point=coords[state.hoverIndex];ctx.save();ctx.setLineDash([3,5]);ctx.strokeStyle='rgba(178,202,245,.48)';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(point.x,padding.top);ctx.lineTo(point.x,height-padding.bottom);ctx.stroke();ctx.restore();ctx.beginPath();ctx.arc(point.x,point.y,7,0,Math.PI*2);ctx.fillStyle='rgba(7,12,26,.95)';ctx.fill();ctx.strokeStyle='#f1f7ff';ctx.lineWidth=2.5;ctx.stroke()}
  updateTrendTooltip(state);
}
function renderCategoryTrend(rawPoints,keyword,goodsCount){
  const points=rawPoints.filter(d=>Number(d.price)>0).sort((a,b)=>Number(a.timestamp)-Number(b.timestamp)),box=$('chart');
  disposeTrendChart();
  if(!points.length){box.innerHTML='<div class="chart-empty">该品类暂无历史价格，等待后续采集。</div>';return}
  const last=points[points.length-1],previous=points.length>1?points[points.length-2]:last,lastPrice=Number(last.price),previousPrice=Number(previous.price),hourChange=lastPrice-previousPrice,hourPercent=previousPrice?hourChange/previousPrice*100:0,dayCutoff=Number(last.timestamp)-86400,dayReference=[...points].reverse().find(point=>Number(point.timestamp)<=dayCutoff)||points[0],dayPrice=Number(dayReference.price),dayChange=lastPrice-dayPrice,dayPercent=dayPrice?dayChange/dayPrice*100:0,direction=hourChange>0?'up':hourChange<0?'down':'flat',directionLabel=hourChange>0?'上涨':hourChange<0?'下跌':'持平',values=points.map(point=>Number(point.price)),low=Math.min(...values),high=Math.max(...values),category=keyword||'全部 GPT 品类',summary=`${category} 最近价格 ${money(lastPrice)}，较上一小时${directionLabel} ${signedMoney(hourChange)}，24 小时变化 ${signedMoney(dayChange)}，30 天区间 ${money(low)} 到 ${money(high)}。`;
  $('trendMeta').innerHTML=`<span>${esc(category)}</span><strong class="quote-price">${money(lastPrice)}</strong><span class="quote-change ${direction}">${directionLabel} ${signedMoney(hourChange)}（${signedPercent(hourPercent)}）</span><span class="quote-note">24小时 ${signedMoney(dayChange)}（${signedPercent(dayPercent)}） · 当前小时 ${Number(last.goods_count||0)} 个有库存商品 / ${goodsCount||0} 个匹配商品</span>`;
  box.innerHTML=`<canvas class="trend-canvas" tabindex="0" role="img" aria-label="${esc(summary)}" aria-describedby="trendChartSummary">您的浏览器不支持 Canvas 走势图。</canvas><div class="chart-tooltip" role="tooltip" aria-hidden="true"></div><p class="chart-sr-summary" id="trendChartSummary">${esc(summary)} 可使用左右方向键逐点查看。</p>`;
  const canvas=box.querySelector('.trend-canvas'),tooltip=box.querySelector('.chart-tooltip'),state={box,canvas,tooltip,points,goodsCount,hoverIndex:null,coords:[],resizeFrame:0};trendChartState=state;drawTrendChart(state);
  const selectFromPointer=event=>{if(!state.plot)return;const rect=canvas.getBoundingClientRect(),pointerX=event.clientX-rect.left,ratio=Math.max(0,Math.min(1,(pointerX-state.plot.left)/Math.max(1,state.plot.right-state.plot.left))),index=nearestTrendIndex(points,state.plot.start+(state.plot.end-state.plot.start)*ratio);if(state.hoverIndex!==index){state.hoverIndex=index;drawTrendChart(state)}};
  canvas.addEventListener('pointermove',selectFromPointer);canvas.addEventListener('pointerdown',event=>{selectFromPointer(event);canvas.focus({preventScroll:true})});canvas.addEventListener('pointerleave',()=>{if(document.activeElement!==canvas){state.hoverIndex=null;drawTrendChart(state)}});canvas.addEventListener('focus',()=>{if(!Number.isInteger(state.hoverIndex))state.hoverIndex=points.length-1;drawTrendChart(state)});canvas.addEventListener('blur',()=>{state.hoverIndex=null;drawTrendChart(state)});canvas.addEventListener('keydown',event=>{if(!['ArrowLeft','ArrowRight','Home','End'].includes(event.key))return;event.preventDefault();const current=Number.isInteger(state.hoverIndex)?state.hoverIndex:points.length-1;state.hoverIndex=event.key==='Home'?0:event.key==='End'?points.length-1:event.key==='ArrowLeft'?Math.max(0,current-1):Math.min(points.length-1,current+1);drawTrendChart(state)});
  if('ResizeObserver' in window){trendResizeObserver=new ResizeObserver(()=>{cancelAnimationFrame(state.resizeFrame);state.resizeFrame=requestAnimationFrame(()=>drawTrendChart(state))});trendResizeObserver.observe(box)}
}
function card(g){
  const discount=g.market_price>g.price&&g.market_price>0?Math.round((1-g.price/g.market_price)*100):0;
  const change=Number(g.price_change||0),percent=Number(g.price_change_percent||0),direction=change>0?'up':'down',symbol=change>0?'↑':'↓',sign=change>0?'+':'-';
  const movement=g.price_changed?`<div class="price-move ${direction}">较上次 ${symbol} ${sign}${money(Math.abs(change))}（${sign}${Math.abs(percent).toFixed(2)}%）</div>`:'';
  const range=g.price_changed_24h?`<div class="price-range">24h 区间 ${money(g.price_24h_low)} – ${money(g.price_24h_high)}</div>`:'';
  const alert=g.sudden_low?`<span class="flash-tag">⚡ 突发低价${Number(g.alert_drop_percent||0)>0?' ↓ '+Number(g.alert_drop_percent).toFixed(2)+'%':''}</span>`:'';
  return `<a class="product" href="${esc(g.link)}" target="_blank" rel="noopener noreferrer"><div class="product-name">${esc(g.name)}</div><div class="shop">${esc(g.shop_name)}</div><div><span class="focus-tag">${esc(g.focus)}${g.low_price?' · 低价':''}</span>${alert}</div><div class="price-row"><div><div><span class="price">${money(g.price)}</span>${g.market_price>g.price?` <span class="market">${money(g.market_price)}</span>`:''}</div>${movement}${range}${discount?`<div class="discount">较标价低 ${discount}%</div>`:''}</div><span class="badge ${g.stock>0?'':'out'}">${g.stock>0?'库存 '+g.stock:'暂时缺货'}</span></div></a>`;
}
function applyFilters(){
  const q=$('query').value.trim().toLowerCase(),shop=$('shop').value,focus=$('focus').value,min=Number($('minPrice').value||0),max=$('maxPrice').value===''?Infinity:Number($('maxPrice').value),stock=$('stock').value,priceMove=$('priceMove').value,sort=$('sort').value;
  filtered=dashboard.goods.filter(g=>(!q||(g.name+' '+g.shop_name).toLowerCase().includes(q))&&(!shop||g.shop_token===shop)&&(!focus||(focus==='LOW'?g.low_price:g.focus===focus))&&g.price>=min&&g.price<=max&&(stock==='all'||(stock==='yes'?g.stock>0:g.stock<=0))&&(priceMove==='all'||(priceMove==='sudden'?g.sudden_low:priceMove==='changed'?g.price_changed_24h:priceMove==='up'?Number(g.price_change_24h)>0:Number(g.price_change_24h)<0)));
  const stockOrder=(a,b)=>(a.stock>0?0:1)-(b.stock>0?0:1);
  filtered.sort((a,b)=>sort==='priority'?(stockOrder(a,b)||a.priority-b.priority||a.price-b.price||a.name.localeCompare(b.name,'zh-CN')):sort==='price-change'?(stockOrder(a,b)||Number(b.price_volatility_24h||0)-Number(a.price_volatility_24h||0)||a.price-b.price):sort==='price-desc'?(stockOrder(a,b)||b.price-a.price):sort==='updated'?(stockOrder(a,b)||(b.snapshot_time||0)-(a.snapshot_time||0)):sort==='name'?(stockOrder(a,b)||a.name.localeCompare(b.name,'zh-CN')):(stockOrder(a,b)||a.price-b.price||a.name.localeCompare(b.name,'zh-CN')));
  visible=24;renderProducts();
}
function renderProducts(){
  $('resultCount').textContent=filtered.length;$('grid').innerHTML=filtered.length?filtered.slice(0,visible).map(card).join(''):'<div class="empty">没有符合当前筛选条件的商品</div>';
  $('more').hidden=visible>=filtered.length;
}
function renderAll(){renderStats();renderShops();renderUpdates();renderTrend();applyFilters();const dataWrite=dashboard.meta.recent_data_write||dashboard.meta.last_update||dashboard.meta.last_collected||0;$('status').className='status-ok';$('status').textContent=dataWrite?'最新写入 '+dateTime(dataWrite):'等待首次采集'}
const wait=ms=>new Promise(resolve=>setTimeout(resolve,ms));
let refreshing=false;
async function refresh(silent=false,attempts=1){
  if(refreshing)return false;refreshing=true;let lastError=null;
  try{
    for(let attempt=0;attempt<attempts;attempt++){
      try{
        const response=await apiFetch(apiBase+'api/dashboard?days=30',{cache:silent?'default':'reload'});
        if(response.status===401){
          try{if(sessionStorage.getItem('gpt-session-reloaded')!=='1'){sessionStorage.setItem('gpt-session-reloaded','1');location.reload();return false}}catch(ignore){}
        }
        if(!response.ok)throw new Error('HTTP '+response.status);
        const payload=await response.json();if(!Array.isArray(payload.goods))throw new Error('invalid dashboard payload');
        dashboard=payload;renderAll();try{sessionStorage.removeItem('gpt-session-reloaded')}catch(ignore){}return true;
      }catch(error){lastError=error;if(attempt+1<attempts)await wait(attempt===0?1200:3000)}
    }
    $('status').className='status-error';
    if(Array.isArray(dashboard.goods)&&dashboard.goods.length){$('status').textContent='实时更新暂时失败，已保留上次数据'}
    else{$('status').textContent='数据暂时加载失败，正在自动重试';$('resultCount').textContent='—';$('grid').innerHTML='<div class="empty">服务器数据仍在，页面将在 30 秒内自动重试。</div>'}
    console.error(lastError);return false;
  }finally{refreshing=false}
}
window.addEventListener('resize',()=>{const state=trendChartState;if(!state)return;cancelAnimationFrame(state.resizeFrame);state.resizeFrame=requestAnimationFrame(()=>drawTrendChart(state))});
['query','shop','minPrice','maxPrice','stock','priceMove','focus','sort'].forEach(id=>$(id).addEventListener(['query','minPrice','maxPrice'].includes(id)?'input':'change',applyFilters));
$('trendKeyword').addEventListener('change',renderTrend);
$('alertCategory').addEventListener('change',renderAlerts);
$('more').addEventListener('click',()=>{visible+=24;renderProducts()});
$('runOpen').addEventListener('click',()=>setRunDrawer(true));$('runClose').addEventListener('click',()=>setRunDrawer(false));$('runOverlay').addEventListener('click',()=>setRunDrawer(false));document.addEventListener('keydown',event=>{if(event.key==='Escape')setRunDrawer(false)});
$('status').textContent='正在加载最新数据…';refresh(true,3);setInterval(()=>{if(document.visibilityState==='visible')refresh(true)},30000);document.addEventListener('visibilitychange',()=>{if(document.visibilityState==='visible')refresh(true,2)});
</script>
</body></html>'''


class ThreadedHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        if path == "/gpt":
            self.send_response(308)
            self.send_header("Location", "/gpt/")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if path.startswith("/gpt/"):
            path = path[4:] or "/"
        query = parse_qs(parsed.query, keep_blank_values=True)
        try:
            if path == "/":
                self._html()
            elif path == "/api/dashboard":
                days = int(query.get("days", ["30"])[0])
                self._json(dashboard_data(days))
            elif path == "/api/health":
                self._json(
                    {"ok": True, "time": int(time.time())},
                    cacheable=False,
                )
            elif path == "/api/goods":
                self._json({"data": dashboard_data(30)["goods"]})
            elif path == "/api/shops":
                dashboard = dashboard_data(30)
                self._json({"data": dashboard["shops"]})
            elif path == "/api/price_history":
                self._price_history(query)
            elif path == "/api/overview":
                self._json({"data": dashboard_data(30)["shops"]})
            else:
                self.send_error(404)
        except WEB_ERRORS as exc:
            self._json({"error": str(exc)}, status=500, cacheable=False)

    def _html(self):
        initial = json.dumps(dashboard_data(30), ensure_ascii=False, separators=(",", ":"))
        initial = initial.replace("</", "<\\/")
        body = HTML.replace("__INITIAL_DATA__", initial).replace(
            "__API_TOKEN__", '""'
        ).encode("utf-8")
        self._send(body, "text/html; charset=utf-8")

    def _price_history(self, query):
        key = query.get("goods_key", [""])[0]
        if "keyword" in query:
            self._keyword_history(query)
            return
        days = max(1, min(int(query.get("days", ["30"])[0]), 365))
        if not key:
            self._json({"error": "missing goods_key"}, status=400)
            return
        self._json(goods_history_data(key, days))

    def _keyword_history(self, query):
        keyword = query.get("keyword", [""])[0].strip()
        days = max(1, min(int(query.get("days", ["30"])[0]), 365))
        self._json(keyword_history_data(keyword, days))

    def _json(self, value, status=200, cacheable=True):
        body = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._send(
            body,
            "application/json; charset=utf-8",
            status=status,
            cacheable=cacheable,
        )

    def _send(self, body, content_type, status=200, cacheable=True):
        etag = 'W/"{}"'.format(hashlib.sha256(body).hexdigest()[:24])
        cache_control = (
            "private, max-age={}, stale-while-revalidate=30".format(
                HTTP_CACHE_SECONDS
            )
            if cacheable and status == 200
            else "no-store, no-cache, must-revalidate, max-age=0"
        )
        if (
            cacheable
            and status == 200
            and self.headers.get("If-None-Match") == etag
        ):
            self.send_response(304)
            self.send_header("ETag", etag)
            self.send_header("Cache-Control", cache_control)
            self.send_header("Vary", "Accept-Encoding")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        use_gzip = "gzip" in self.headers.get("Accept-Encoding", "").lower() and len(body) > 1024
        if use_gzip:
            body = gzip.compress(body, compresslevel=6)
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", cache_control)
        if cacheable and status == 200:
            self.send_header("ETag", etag)
        else:
            self.send_header("Pragma", "no-cache")
            self.send_header("Expires", "0")
        self.send_header("Vary", "Accept-Encoding")
        if use_gzip:
            self.send_header("Content-Encoding", "gzip")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        return


app = Flask(__name__)
app.config["JSON_AS_ASCII"] = False


def flask_response(body, content_type, status=200, cacheable=True):
    if isinstance(body, str):
        body = body.encode("utf-8")
    etag = 'W/"{}"'.format(hashlib.sha256(body).hexdigest()[:24])
    cache_control = (
        "public, max-age={}, s-maxage=30, stale-while-revalidate=60".format(
            HTTP_CACHE_SECONDS
        )
        if cacheable and status == 200
        else "no-store, no-cache, must-revalidate, max-age=0"
    )
    if cacheable and status == 200 and request.headers.get("If-None-Match") == etag:
        response = Response(status=304)
    else:
        response = Response(body, status=status, content_type=content_type)
    response.headers["Cache-Control"] = cache_control
    response.headers["Vary"] = "Accept-Encoding"
    if cacheable and status == 200:
        response.headers["ETag"] = etag
    return response


def flask_json(value, status=200, cacheable=True):
    body = json.dumps(
        value, ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")
    return flask_response(
        body, "application/json; charset=utf-8", status, cacheable
    )


@app.before_request
def protect_public_data_api():
    if request.path.startswith("/api/") and request.path != "/api/health":
        denied = validate_web_session()
        if denied:
            message, status = denied
            response = flask_json({"error": message}, status, False)
            if status == 429:
                response.headers["Retry-After"] = "60"
            return response
    return None


@app.after_request
def add_web_security_headers(response):
    response.headers["Cross-Origin-Resource-Policy"] = "same-origin"
    response.headers["Cross-Origin-Opener-Policy"] = "same-origin"
    response.headers["X-Permitted-Cross-Domain-Policies"] = "none"
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; script-src 'self' 'unsafe-inline'; "
        "style-src 'self' 'unsafe-inline'; img-src 'self' data: https:; "
        "connect-src 'self'; frame-ancestors 'self'; base-uri 'self'; "
        "form-action 'self'"
    )
    if request.path.startswith("/api/") and request.path != "/api/health":
        response.headers["Cache-Control"] = "private, no-store, max-age=0"
        response.headers["Vary"] = "Accept-Encoding, Cookie"
        response.headers["X-Robots-Tag"] = "noindex, nofollow, noarchive, nosnippet"
    return response


@app.route("/")
def flask_index():
    session_token, api_token = reusable_web_session() or issue_web_session()
    initial = json.dumps(
        {
            "meta": {
                "generated_at": int(time.time()), "last_collected": 0,
                "recent_data_write": 0, "last_completed_run": 0,
                "last_update": 0, "collecting": False,
                "refresh_seconds": 30, "collection_interval": 600,
            },
            "goods": [], "shops": [], "updates": [],
            "stats": {
                "goods": 0, "shops": 0, "k12_goods": 0, "cheap_goods": 0,
                "price_changed_24h": 0,
                "average_price": 0, "median_price": 0, "in_stock": 0,
            },
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).replace("</", "<\\/")
    body = HTML.replace("__INITIAL_DATA__", initial).replace(
        "__API_TOKEN__", json.dumps(api_token)
    )
    response = flask_response(body, "text/html; charset=utf-8", cacheable=False)
    response.set_cookie(
        "gpt_session", session_token, max_age=WEB_SESSION_TTL,
        secure=WEB_COOKIE_SECURE, httponly=True, samesite="Lax",
        path=WEB_COOKIE_PATH,
    )
    return response


@app.route("/robots.txt")
def flask_robots():
    api_path = ("" if WEB_COOKIE_PATH == "/" else WEB_COOKIE_PATH) + "/api/"
    return flask_response(
        "User-agent: *\nDisallow: {}\nCrawl-delay: 10\n".format(api_path),
        "text/plain; charset=utf-8",
        cacheable=False,
    )


@app.route("/api/dashboard")
def flask_dashboard():
    try:
        return flask_json(dashboard_data(request.args.get("days", "30")))
    except WEB_ERRORS as exc:
        return flask_json({"error": str(exc)}, 500, False)


@app.route("/api/health")
def flask_health():
    return flask_json(
        {
            "ok": True,
            "time": int(time.time()),
            "database": "mysql" if is_mysql() else "sqlite",
            "redis": redis_health(),
        },
        cacheable=False,
    )


@app.route("/api/goods")
def flask_goods():
    return flask_json({"data": dashboard_data(30)["goods"]})


@app.route("/api/shops")
@app.route("/api/overview")
def flask_shops():
    return flask_json({"data": dashboard_data(30)["shops"]})


@app.route("/api/price_history")
def flask_price_history():
    try:
        days = max(1, min(int(request.args.get("days", "30")), 365))
        if "keyword" in request.args:
            return flask_json(
                keyword_history_data(request.args.get("keyword", "").strip(), days)
            )
        goods_key = request.args.get("goods_key", "")
        if not goods_key:
            return flask_json({"error": "missing goods_key"}, 400, False)
        return flask_json(goods_history_data(goods_key, days))
    except WEB_ERRORS as exc:
        return flask_json({"error": str(exc)}, 500, False)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8898"))
    print("GPT monitor listening on 127.0.0.1:{}".format(port), flush=True)
    ThreadedHTTPServer(("127.0.0.1", port), Handler).serve_forever()
