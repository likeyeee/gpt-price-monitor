#!/usr/bin/env python3
"""Polite, bounded-concurrency collector for all discovered GPT shops."""
import fcntl
import gzip
import json
import os
import re
import ssl
import sys
import threading
import time
import multiprocessing
import random
import signal
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from cache_backend import (
    bump_data_version,
    client as redis_client,
    distributed_lock,
    key as redis_key,
)
from storage import DB_ERRORS, connect as db_connect, is_mysql, table_columns


LOCK_PATH = os.environ.get("GPT_SCRAPE_LOCK", "/tmp/gpt-price-monitor-scrape.lock")
BASE = "https://pay.ldxp.cn"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
MAX_WORKERS = max(1, min(int(os.environ.get("GPT_SCRAPE_WORKERS", "4")), 8))
MIN_REQUEST_GAP = 2.0
PLATFORM_COOLDOWN_SECONDS = 900
PLATFORM_COOLDOWN_FILE = os.environ.get("GPT_PLATFORM_COOLDOWN_FILE", os.path.expanduser("~/.cache/gpt-price-monitor-platform-cooldown"))
PLATFORM_RATE_FILE = os.environ.get(
    "GPT_PLATFORM_RATE_FILE", "/tmp/gpt-price-monitor-platform-rate.lock"
)
MIN_RUN_GAP = 300
PAGE_SIZE = 1000
COLLECTION_BUDGET_SECONDS = max(
    900, min(int(os.environ.get("GPT_SCRAPE_BUDGET_SECONDS", "5100")), 5100)
)
COLLECTION_LOCK_TTL = max(
    120, min(int(os.environ.get("GPT_COLLECTION_LOCK_TTL", "300")), 900)
)
DB_WRITE_LOCK_WAIT = max(
    5, min(int(os.environ.get("GPT_DB_WRITE_LOCK_WAIT", "30")), 120)
)
WORKER_SHUTDOWN_GRACE = 45
BOOTSTRAP_TOKENS = (
    "plus123", "WOXP888", "3KUOP84R", "282D9KDL", "GUBERQA2", "2W1EEK4J", "AZX4SPJ0",
    "ZQXOSYAD", "jiuyuan", "xiangjiao", "74U8YXR0", "xdstore", "B7WC7Q6F",
    "ZSYEBF1I", "CodexBro", "MA979FTP", "90W30EMY", "gptvip", "lanyy", "021.la",
    "xuanplus", "9T4B9ZQL", "six", "33X1D2BV", "1VI8KLZZ", "jingtool",
    "CodexPP", "I5BQWERD",
)
CORE_KEYWORDS = ("gpt", "chatgpt", "openai")
ACCOUNT_KEYWORDS = (
    "plus", "pro", "team", "api", "账号", "成品", "代充", "直充", "充值",
    "订阅", "会员", "额度", "共享", "独享", "月卡", "年卡",
)


class RequestGate:
    """Limit request start rate across all workers for the same upstream host."""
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


REQUEST_GATE = RequestGate(MIN_REQUEST_GAP)
PLATFORM_COOLDOWN_LOCK = threading.Lock()
PLATFORM_BLOCKED_UNTIL = 0.0
STOP_REQUESTED = threading.Event()


class PlatformCooldown(RuntimeError):
    pass


def request_shutdown(signum, _frame):
    """Ask the parent/workers to finish their current short operation and stop."""
    first_request = not STOP_REQUESTED.is_set()
    STOP_REQUESTED.set()
    if first_request:
        print(
            "received signal {}; finishing the collection as partial".format(signum),
            file=sys.stderr,
            flush=True,
        )


def mark_platform_blocked():
    global PLATFORM_BLOCKED_UNTIL
    until_wall = time.time() + PLATFORM_COOLDOWN_SECONDS
    with PLATFORM_COOLDOWN_LOCK:
        PLATFORM_BLOCKED_UNTIL = max(PLATFORM_BLOCKED_UNTIL, time.monotonic() + PLATFORM_COOLDOWN_SECONDS)
        try:
            cooldown_path = Path(PLATFORM_COOLDOWN_FILE)
            cooldown_path.parent.mkdir(parents=True, exist_ok=True)
            cooldown_path.write_text(str(until_wall), encoding="ascii")
        except OSError:
            pass


def platform_cooldown_remaining():
    global PLATFORM_BLOCKED_UNTIL
    with PLATFORM_COOLDOWN_LOCK:
        remaining = max(0.0, PLATFORM_BLOCKED_UNTIL - time.monotonic())
        try:
            persisted_until = float(Path(PLATFORM_COOLDOWN_FILE).read_text(encoding="ascii").strip())
        except (OSError, ValueError):
            persisted_until = 0.0
        persisted_remaining = max(0.0, persisted_until - time.time())
        if persisted_remaining > remaining:
            PLATFORM_BLOCKED_UNTIL = time.monotonic() + persisted_remaining
            remaining = persisted_remaining
        return remaining


def is_target(name, description=""):
    text = ((name or "") + " " + (description or "")).lower()
    return any(word in text for word in CORE_KEYWORDS) and any(
        word in text for word in ACCOUNT_KEYWORDS
    )


def related_shop_text(info):
    values = [info.get("description") or "", info.get("link") or ""]
    for button in info.get("link_buttons") or []:
        if isinstance(button, dict):
            values.extend(
                str(button.get(key) or "")
                for key in ("name", "title", "text", "label", "link", "url", "href")
            )
        elif button:
            values.append(str(button))
    values.extend(str(script) for script in info.get("js") or [] if script)
    return " ".join(values)


def post_json(path, payload, token):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = Request(BASE + path, data=data, headers={
        "User-Agent": UA,
        "Accept": "application/json",
        "Accept-Encoding": "identity",
        "Content-Type": "application/json",
        "Referer": BASE + "/shop/" + token,
    })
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
            with urlopen(request, timeout=20, context=context) as response:
                raw = response.read()
                if response.headers.get("Content-Encoding", "").lower() == "gzip" or raw.startswith(b"\x1f\x8b"):
                    raw = gzip.decompress(raw)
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
                raise PlatformCooldown("upstream returned HTTP {}; cooling down for {}s".format(exc.code, PLATFORM_COOLDOWN_SECONDS))
            if attempt:
                raise
        except Exception:
            if attempt:
                raise
        time.sleep(random.uniform(1.0, 2.0))


def fetch_shop(token):
    """Network-only phase; all SQLite writes happen in the main thread."""
    try:
        info_response = post_json("/shopApi/Shop/info", {"token": token}, token)
        if info_response.get("code") != 1:
            return {"token": token, "info": None, "goods": [], "error": None}
        goods_response = post_json("/shopApi/Shop/goodsList", {
            "token": token, "keywords": "", "category_id": "", "goods_type": "card",
            "page": 1, "pageSize": PAGE_SIZE,
        }, token)
        if goods_response.get("code") != 1:
            return {"token": token, "info": info_response["data"], "goods": [],
                    "error": "goods API returned code {}".format(goods_response.get("code"))}
        goods = goods_response.get("data", {}).get("list", [])
        total = int((goods_response.get("data") or {}).get("total") or len(goods))
        page = 2
        while len(goods) < total and page <= 50:
            extra = post_json("/shopApi/Shop/goodsList", {
                "token": token, "keywords": "", "category_id": "", "goods_type": "card",
                "page": page, "pageSize": PAGE_SIZE,
            }, token)
            rows = (extra.get("data") or {}).get("list", []) if extra.get("code") == 1 else []
            if not rows:
                break
            goods.extend(rows)
            page += 1
        return {
            "token": token,
            "info": info_response["data"],
            "goods": goods,
            "error": None,
        }
    except PlatformCooldown as exc:
        return {"token": token, "info": None, "goods": [], "error": str(exc)[:300]}
    except Exception as exc:
        return {"token": token, "info": None, "goods": [], "error": str(exc)[:300]}


def ensure_schema(conn):
    if is_mysql():
        columns = table_columns(conn, "collection_runs")
        required = {"candidates_found", "item_links_found"}
        if not required.issubset(columns):
            raise RuntimeError("MySQL schema is incomplete; run mysql_schema.sql")
        return
    conn.executescript("""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS collection_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            started_at INTEGER NOT NULL,
            finished_at INTEGER,
            status TEXT NOT NULL,
            shops_checked INTEGER DEFAULT 0,
            goods_collected INTEGER DEFAULT 0,
            error_count INTEGER DEFAULT 0,
            message TEXT
        );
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
        CREATE TABLE IF NOT EXISTS discovery_keywords (
            name TEXT PRIMARY KEY,
            source_shop TEXT,
            goods_type TEXT,
            first_seen INTEGER NOT NULL,
            last_seen INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_discovery_keywords_seen
            ON discovery_keywords(last_seen DESC);
        CREATE INDEX IF NOT EXISTS idx_snapshots_time ON price_snapshots(timestamp);
        CREATE INDEX IF NOT EXISTS idx_snapshots_goods_time_desc
            ON price_snapshots(goods_key, timestamp DESC);
        CREATE UNIQUE INDEX IF NOT EXISTS uq_snapshots_goods_time
            ON price_snapshots(goods_key, timestamp);
    """)
    columns = table_columns(conn, "collection_runs")
    if "candidates_found" not in columns:
        conn.execute("ALTER TABLE collection_runs ADD COLUMN candidates_found INTEGER DEFAULT 0")
    if "item_links_found" not in columns:
        conn.execute("ALTER TABLE collection_runs ADD COLUMN item_links_found INTEGER DEFAULT 0")


def store_shop(cursor, result, batch_timestamp):
    token = result["token"]
    info = result["info"]
    now = int(time.time())
    if result["error"]:
        raise RuntimeError(result["error"])
    if info is None:
        cursor.execute("UPDATE shops SET active=0,last_seen=? WHERE token=?", (now, token))
        cursor.execute("UPDATE goods SET active=0,last_seen=? WHERE shop_token=?", (now, token))
        return 0, 0, 0

    cursor.execute("""
        INSERT INTO shops(token,name,link,description,sell_count,avatar,first_seen,last_seen,active)
        VALUES(?,?,?,?,?,?,?,?,1)
        ON CONFLICT(token) DO UPDATE SET name=excluded.name,link=excluded.link,
        description=excluded.description,sell_count=excluded.sell_count,
        avatar=excluded.avatar,last_seen=excluded.last_seen,active=1
    """, (
        token, info.get("nickname") or token, info.get("link") or BASE + "/shop/" + token,
        (info.get("description") or "")[:500], int(info.get("sell_count") or 0),
        info.get("avatar") or "", now, now,
    ))
    cursor.execute("UPDATE goods SET active=0,last_seen=? WHERE shop_token=?", (now, token))
    matched = 0
    associated_shops = set()
    associated_items = set()
    shop_text = related_shop_text(info)
    for linked_token in re.findall(
        r"(?:https?:)?//pay\.ldxp\.cn/shop/([A-Za-z0-9._-]+)", shop_text, re.I
    ):
        if linked_token and linked_token != token:
            associated_shops.add(linked_token)
            cursor.execute("""
                INSERT INTO discovery_candidates(token,source,keyword,first_seen,last_seen,status)
                VALUES(?,?,?, ?,?,'pending')
                ON CONFLICT(token) DO UPDATE SET last_seen=excluded.last_seen,
                    status=CASE WHEN discovery_candidates.status='verified'
                                THEN 'verified' ELSE 'pending' END
            """, (linked_token, "shop-description", info.get("nickname") or token, now, now))
    for linked_key in re.findall(
        r"(?:https?:)?//pay\.ldxp\.cn/item/([A-Za-z0-9_-]+)", shop_text, re.I
    ):
        if linked_key:
            associated_items.add(linked_key)
            cursor.execute("""
                INSERT INTO discovery_item_links(
                    goods_key,source_shop,source_goods_key,first_seen,last_seen,status
                ) VALUES(?,?,?, ?,?,'pending')
                ON CONFLICT(goods_key) DO UPDATE SET last_seen=excluded.last_seen,
                    source_shop=excluded.source_shop,
                    status=CASE WHEN discovery_item_links.status='resolved'
                                THEN 'resolved' ELSE discovery_item_links.status END
            """, (linked_key, token, "", now, now))
    for product in result["goods"]:
        name = product.get("name") or ""
        description = (product.get("description") or "")[:500]
        key = product.get("goods_key") or ""
        normalized_name = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", name)).strip()
        if normalized_name:
            cursor.execute("""
                INSERT INTO discovery_keywords(name,source_shop,goods_type,first_seen,last_seen)
                VALUES(?,?,'card',?,?)
                ON CONFLICT(name) DO UPDATE SET source_shop=excluded.source_shop,
                goods_type=excluded.goods_type,last_seen=excluded.last_seen
            """, (normalized_name, token, now, now))
        association_text = " ".join((name, description, product.get("link") or ""))
        for linked_token in re.findall(
            r"(?:https?:)?//pay\.ldxp\.cn/shop/([A-Za-z0-9._-]+)", association_text, re.I
        ):
            if linked_token and linked_token != token:
                associated_shops.add(linked_token)
                cursor.execute("""
                    INSERT INTO discovery_candidates(
                        token,source,keyword,first_seen,last_seen,status
                    ) VALUES(?,?,?, ?,?,'pending')
                    ON CONFLICT(token) DO UPDATE SET
                        last_seen=excluded.last_seen,
                        source=CASE WHEN discovery_candidates.status='verified'
                                    THEN discovery_candidates.source ELSE excluded.source END,
                        keyword=CASE WHEN discovery_candidates.status='verified'
                                     THEN discovery_candidates.keyword ELSE excluded.keyword END,
                        status=CASE WHEN discovery_candidates.status='verified'
                                    THEN 'verified' ELSE 'pending' END
                """, (linked_token, "product-association", name[:200], now, now))
        for linked_key in re.findall(
            r"(?:https?:)?//pay\.ldxp\.cn/item/([A-Za-z0-9_-]+)", association_text, re.I
        ):
            if linked_key and linked_key != key:
                associated_items.add(linked_key)
                cursor.execute("""
                    INSERT INTO discovery_item_links(
                        goods_key,source_shop,source_goods_key,first_seen,last_seen,status
                    ) VALUES(?,?,?,?,?,'pending')
                    ON CONFLICT(goods_key) DO UPDATE SET
                        last_seen=excluded.last_seen,
                        source_shop=excluded.source_shop,
                        source_goods_key=excluded.source_goods_key,
                        status=CASE WHEN discovery_item_links.status='resolved'
                                    THEN 'resolved' ELSE discovery_item_links.status END
                """, (linked_key, token, key, now, now))
        if not is_target(name, description):
            continue
        if not key:
            continue
        category = product.get("category") or {}
        cursor.execute("""
            INSERT INTO goods(goods_key,shop_token,name,link,image,category,first_seen,last_seen,active)
            VALUES(?,?,?,?,?,?,?,?,1)
            ON CONFLICT(goods_key) DO UPDATE SET shop_token=excluded.shop_token,
            name=excluded.name,link=excluded.link,image=excluded.image,
            category=excluded.category,last_seen=excluded.last_seen,active=1
        """, (
            key, token, name, product.get("link") or "", product.get("image") or "",
            category.get("name") or "", now, now,
        ))
        extension = product.get("extend") or {}
        cursor.execute("""
            INSERT INTO price_snapshots(goods_key,price,market_price,stock,timestamp)
            VALUES(?,?,?,?,?)
            ON CONFLICT(goods_key,timestamp) DO UPDATE SET
            price=excluded.price,market_price=excluded.market_price,
            stock=excluded.stock
        """, (
            key, float(product.get("price") or 0), float(product.get("market_price") or 0),
            int(extension.get("stock_count") or 0), batch_timestamp,
        ))
        matched += 1
    return matched, len(associated_shops), len(associated_items)


def store_result(result, batch_timestamp):
    """Persist one fetched shop in its own short transaction."""
    for attempt in range(3):
        connection = db_connect(timeout=30)
        try:
            cursor = connection.cursor()
            counts = store_shop(cursor, result, batch_timestamp)
            connection.commit()
            return counts
        except DB_ERRORS as exc:
            try:
                connection.rollback()
            except DB_ERRORS:
                pass
            mysql_code = exc.args[0] if exc.args else None
            if is_mysql() and mysql_code in (1205, 1213) and attempt < 2:
                time.sleep(random.uniform(0.15, 0.5) * (attempt + 1))
                continue
            raise
        except Exception:
            try:
                connection.rollback()
            except DB_ERRORS:
                pass
            raise
        finally:
            connection.close()


def redis_collection_worker(run_id, batch_timestamp, stop_event=None):
    """Reliable Redis-list worker; the upstream file gate remains global."""
    connection = redis_client()
    if connection is None:
        return
    queue = redis_key("queue", "collection", run_id, "ready")
    processing = redis_key("queue", "collection", run_id, "processing")
    counters = redis_key("queue", "collection", run_id, "counters")
    while (
        not STOP_REQUESTED.is_set()
        and not (stop_event is not None and stop_event.is_set())
        and platform_cooldown_remaining() <= 0
    ):
        try:
            raw = connection.brpoplpush(queue, processing, timeout=3)
        except Exception as exc:
            if exc.__class__.__name__ == "TimeoutError":
                return
            raise
        if raw is None:
            return
        token = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw)
        try:
            with distributed_lock("shop:{}".format(token), ttl=1800, wait=2) as acquired:
                if not acquired:
                    connection.lrem(processing, 1, raw)
                    connection.rpush(queue, raw)
                    continue
                result = fetch_shop(token)
                write_acquired = False
                while (
                    not STOP_REQUESTED.is_set()
                    and not (stop_event is not None and stop_event.is_set())
                ):
                    with distributed_lock(
                        "db-write", ttl=600, wait=DB_WRITE_LOCK_WAIT
                    ) as write_acquired:
                        if not write_acquired:
                            continue
                        matched, candidates, items = store_result(
                            result, batch_timestamp
                        )
                        bump_data_version()
                    break
                if not write_acquired:
                    # Keep the fetched shop eligible for a later worker/run when
                    # the parent asks us to stop while the DB writer is busy.
                    connection.rpush(queue, raw)
                    return
            connection.hincrby(counters, "checked", 1)
            connection.hincrby(counters, "collected", matched)
            connection.hincrby(counters, "candidates", candidates)
            connection.hincrby(counters, "items", items)
            print("worker {}: {} -> {} GPT products".format(os.getpid(), token, matched), flush=True)
        except Exception as exc:
            connection.hincrby(counters, "checked", 1)
            connection.hincrby(counters, "errors", 1)
            connection.hset(counters, "last_error", str(exc)[:300])
            print("worker {}: {} ERROR {}".format(os.getpid(), token, exc), file=sys.stderr, flush=True)
        finally:
            connection.lrem(processing, 1, raw)


def redis_collection_counts(run_id, connection=None):
    """Read durable progress for a running or interrupted Redis queue."""
    connection = connection or redis_client()
    empty = {
        "checked": 0, "collected": 0, "candidates": 0,
        "items": 0, "errors": 0, "pending": 0,
    }
    if connection is None:
        return empty
    queue = redis_key("queue", "collection", run_id, "ready")
    processing = redis_key("queue", "collection", run_id, "processing")
    counters = redis_key("queue", "collection", run_id, "counters")
    try:
        raw_counts = connection.hgetall(counters)
        counts = {}
        for name in ("checked", "collected", "candidates", "items", "errors"):
            value = raw_counts.get(name, raw_counts.get(name.encode("utf-8"), 0))
            try:
                counts[name] = int(value)
            except (TypeError, ValueError):
                counts[name] = 0
        counts["pending"] = int(
            connection.llen(queue) + connection.llen(processing)
        )
        return counts
    except Exception:
        return empty


def wait_for_workers(workers, deadline):
    """Wait on all workers against one shared wall-clock deadline."""
    while True:
        alive = [worker for worker in workers if worker.is_alive()]
        if not alive or STOP_REQUESTED.is_set() or time.monotonic() >= deadline:
            return alive
        remaining = max(0.0, deadline - time.monotonic())
        for worker in alive:
            worker.join(timeout=min(0.25, remaining))
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0 or STOP_REQUESTED.is_set():
                break


def stop_workers(workers, stop_event=None):
    """Cooperatively stop children, then force only those that do not exit."""
    alive = [worker for worker in workers if worker.is_alive()]
    if stop_event is not None:
        stop_event.set()
    shutdown_deadline = time.monotonic() + WORKER_SHUTDOWN_GRACE
    while alive and time.monotonic() < shutdown_deadline:
        for worker in alive:
            worker.join(timeout=0.25)
        alive = [worker for worker in alive if worker.is_alive()]
    for worker in alive:
        worker.terminate()
        worker.join(timeout=5)
    alive = [worker for worker in alive if worker.is_alive()]
    for worker in alive:
        os.kill(worker.pid, signal.SIGKILL)
        worker.join(timeout=5)


def run_redis_collection(run_id, tokens, batch_timestamp, deadline):
    connection = redis_client()
    if connection is None:
        return None
    queue = redis_key("queue", "collection", run_id, "ready")
    processing = redis_key("queue", "collection", run_id, "processing")
    counters = redis_key("queue", "collection", run_id, "counters")
    connection.delete(queue, processing, counters)
    if tokens:
        connection.rpush(queue, *tokens)
    connection.hset(counters, mapping={
        "checked": 0,
        "collected": 0,
        "candidates": 0,
        "items": 0,
        "errors": 0,
    })
    for redis_queue_key in (queue, processing, counters):
        connection.expire(redis_queue_key, 10800)

    # Spawn is safe even while the parent owns the Redis renewal thread.
    context = multiprocessing.get_context("spawn")
    worker_stop = context.Event()
    workers = [
        context.Process(
            target=redis_collection_worker,
            args=(run_id, batch_timestamp, worker_stop),
        )
        for _ in range(min(MAX_WORKERS, max(1, len(tokens))))
    ]
    for worker in workers:
        worker.start()

    stop_reason = ""
    alive = wait_for_workers(workers, deadline)
    if alive:
        stop_reason = (
            "shutdown requested" if STOP_REQUESTED.is_set()
            else "collection time budget exhausted"
        )
        stop_workers(alive, worker_stop)
    for worker in workers:
        if worker.exitcode not in (0, None) and not stop_reason:
            connection.hincrby(counters, "errors", 1)

    # A worker can die after moving a job to processing. Return those jobs to
    # the ready queue; the unique snapshot key makes one controlled retry safe.
    stranded = connection.lrange(processing, 0, -1)
    for raw in stranded:
        connection.lrem(processing, 1, raw)
        connection.rpush(queue, raw)

    remaining = deadline - time.monotonic()
    if (
        stranded and not stop_reason and not STOP_REQUESTED.is_set()
        and remaining > 5 and platform_cooldown_remaining() <= 0
    ):
        recovery = context.Process(
            target=redis_collection_worker,
            args=(run_id, batch_timestamp, worker_stop),
        )
        recovery.start()
        recovery_alive = wait_for_workers([recovery], deadline)
        if recovery_alive:
            stop_reason = "collection time budget exhausted"
            stop_workers(recovery_alive, worker_stop)
        elif recovery.exitcode not in (0, None):
            connection.hincrby(counters, "errors", 1)

    counts = redis_collection_counts(run_id, connection)
    if STOP_REQUESTED.is_set() and not stop_reason:
        stop_reason = "shutdown requested"
    if stop_reason:
        counts["errors"] += 1
        counts["stop_reason"] = stop_reason
    return counts


def close_orphaned_collection_runs(conn):
    """Close runs left behind by a hard kill after this process owns the lock."""
    rows = conn.execute(
        "SELECT id,started_at FROM collection_runs WHERE status='running' "
        "ORDER BY id"
    ).fetchall()
    if not rows:
        return
    finished_at = int(time.time())
    for row in rows:
        run_id = int(row[0])
        counts = redis_collection_counts(run_id)
        productive = counts["checked"] > 0 or counts["collected"] > 0
        status = "partial" if productive else "interrupted"
        message = (
            "recovered orphaned run: checked {}, stored {} products, {} pending"
        ).format(counts["checked"], counts["collected"], counts["pending"])
        conn.execute("""
            UPDATE collection_runs SET finished_at=?,status=?,shops_checked=?,
            goods_collected=?,error_count=?,message=?,candidates_found=?,
            item_links_found=? WHERE id=? AND status='running'
        """, (
            finished_at, status, counts["checked"], counts["collected"],
            max(1, counts["errors"]), message, counts["candidates"],
            counts["items"], run_id,
        ))
        print("{} (#{}): {}".format(message, run_id, status), flush=True)
    conn.commit()
    bump_data_version()


def collect():
    started = int(time.time())
    deadline = time.monotonic() + COLLECTION_BUDGET_SECONDS
    conn = db_connect(timeout=30)
    ensure_schema(conn)
    previous = conn.execute(
        "SELECT finished_at FROM collection_runs WHERE finished_at IS NOT NULL "
        "AND status IN ('success','partial') "
        "ORDER BY id DESC LIMIT 1"
    ).fetchone()
    close_orphaned_collection_runs(conn)
    if previous and started - int(previous[0]) < MIN_RUN_GAP:
        print("collection skipped: previous run finished {} seconds ago; cooldown is {} seconds".format(
            started - int(previous[0]), MIN_RUN_GAP), flush=True)
        conn.close()
        return 0
    cursor = conn.cursor()
    persisted_cooldown = platform_cooldown_remaining()
    if persisted_cooldown > 0:
        message = "upstream cooldown active for {:.0f}s; no platform requests sent".format(persisted_cooldown)
        cursor.execute("INSERT INTO collection_runs(started_at,finished_at,status,shops_checked,goods_collected,error_count,message) VALUES(?,?,?,?,?,?,?)",
                       (started, started, "skipped", 0, 0, 0, message))
        conn.commit()
        conn.close()
        print("collection skipped: {}".format(message), flush=True)
        return 0
    cursor.execute("INSERT INTO collection_runs(started_at,status) VALUES(?,?)", (started, "running"))
    run_id = cursor.lastrowid
    conn.commit()
    tokens = set(BOOTSTRAP_TOKENS)
    tokens.update(row[0] for row in cursor.execute("SELECT token FROM shops").fetchall())
    tokens = sorted(token for token in tokens if token)
    checked = collected = errors = candidates_found = item_links_found = 0
    pending = len(tokens)
    status = "failed"
    message = "collection did not complete"
    print("collecting {} discovered shops with {} polite workers ({}s request gap)".format(
        len(tokens), MAX_WORKERS, MIN_REQUEST_GAP), flush=True)

    try:
        queue_counts = run_redis_collection(run_id, tokens, started, deadline)
        if queue_counts is not None:
            checked = queue_counts.get("checked", 0)
            collected = queue_counts.get("collected", 0)
            candidates_found = queue_counts.get("candidates", 0)
            item_links_found = queue_counts.get("items", 0)
            errors = queue_counts.get("errors", 0)
            pending = queue_counts.get("pending", 0)
            stop_reason = queue_counts.get("stop_reason", "")
            if pending and not stop_reason:
                errors += 1
            print(
                "redis queue complete: checked {}, pending {}, errors {}".format(
                    checked, pending, errors
                ),
                flush=True,
            )
        else:
            pending = 0
            with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
                futures = [pool.submit(fetch_shop, token) for token in tokens]
                for future in as_completed(futures):
                    result = future.result()
                    checked += 1
                    try:
                        count, candidate_count, item_count = store_shop(cursor, result, started)
                        collected += count
                        candidates_found += candidate_count
                        item_links_found += item_count
                        conn.commit()
                        bump_data_version()
                        print("{}/{}: {} GPT products".format(checked, len(tokens), count), flush=True)
                    except Exception as exc:
                        errors += 1
                        conn.rollback()
                        print("{}: ERROR {}".format(result["token"], exc), file=sys.stderr, flush=True)
        if queue_counts is not None and queue_counts.get("stop_reason"):
            status = "partial"
            message = "{}: checked {} shops, stored {} products, {} pending".format(
                queue_counts["stop_reason"], checked, collected, pending
            )
        else:
            status = "success" if errors == 0 else "partial"
            message = "checked {} discovered shops, stored {} products, {} pending".format(
                checked, collected, pending
            )
        if STOP_REQUESTED.is_set() and status == "success":
            status = "partial"
            errors += 1
            message = "shutdown requested after {} shops; partial results saved".format(
                checked
            )
    except Exception as exc:
        status = "failed"
        message = str(exc)[:500]
        errors += 1
        raise
    finally:
        cursor.execute("""
            UPDATE collection_runs SET finished_at=?,status=?,shops_checked=?,
            goods_collected=?,error_count=?,message=?,candidates_found=?,
            item_links_found=? WHERE id=?
        """, (int(time.time()), status, checked, collected, errors, message,
              candidates_found, item_links_found, run_id))
        conn.commit()
        bump_data_version()
        conn.close()
    print("collection complete: {}".format(message), flush=True)
    return 0 if status in ("success", "partial") else 1


if __name__ == "__main__":
    STOP_REQUESTED.clear()
    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)
    with open(LOCK_PATH, "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except IOError:
            print("another collection is already running", file=sys.stderr)
            sys.exit(0)
        with distributed_lock(
            "collection", ttl=COLLECTION_LOCK_TTL, wait=0, auto_renew=True
        ) as acquired:
            if not acquired:
                print("another distributed collection is already running", file=sys.stderr)
                sys.exit(0)
            sys.exit(collect())
