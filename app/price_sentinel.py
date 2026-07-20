#!/usr/bin/env python3
"""Continuously recheck price-sensitive GPT shops without burst traffic."""
import os
import signal
import sys
import threading
import time

from cache_backend import (
    bump_data_version,
    client as redis_client,
    distributed_lock,
    key as redis_key,
)
from scrape_gpt import (
    BASE,
    PAGE_SIZE,
    PlatformCooldown,
    is_target,
    platform_cooldown_remaining,
    post_json,
)
from storage import DB_ERRORS, connect as db_connect, is_mysql


CYCLE_SECONDS = max(45, int(os.environ.get("GPT_SENTINEL_CYCLE_SECONDS", "60")))
BATCH_SIZE = max(6, min(30, int(os.environ.get("GPT_SENTINEL_BATCH_SIZE", "18"))))
CORE_SHOPS = max(2, min(BATCH_SIZE - 1, int(os.environ.get("GPT_SENTINEL_CORE_SHOPS", "6"))))
LOW_PRICE_LIMIT = max(0.01, float(os.environ.get("GPT_SENTINEL_LOW_PRICE", "10")))
RECHECK_SECONDS = max(8, min(20, int(os.environ.get("GPT_SENTINEL_RECHECK_SECONDS", "10"))))
RECENT_DROP_SECONDS = max(120, int(os.environ.get("GPT_SENTINEL_RECENT_DROP_SECONDS", "900")))
SHOP_LOCK_TTL = max(120, int(os.environ.get("GPT_SENTINEL_SHOP_LOCK_TTL", "300")))
DB_WRITE_LOCK_WAIT = max(
    15, min(60, int(os.environ.get("GPT_SENTINEL_DB_WRITE_LOCK_WAIT", "30")))
)
STOP_REQUESTED = threading.Event()
FALLBACK_CURSOR = 0
FALLBACK_PAGES = {}
FALLBACK_RETRIES = set()


def request_shutdown(signum, _frame):
    if not STOP_REQUESTED.is_set():
        print("sentinel received signal {}; stopping cleanly".format(signum), flush=True)
    STOP_REQUESTED.set()


def ensure_schema():
    with db_connect(mapping=True, timeout=20) as connection:
        if is_mysql():
            connection.execute("""
                CREATE TABLE IF NOT EXISTS low_price_alerts (
                    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
                    goods_key VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
                    shop_token VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
                    product_name VARCHAR(512) NOT NULL,
                    old_price DECIMAL(16,4) NOT NULL DEFAULT 0,
                    new_price DECIMAL(16,4) NOT NULL,
                    stock BIGINT NOT NULL DEFAULT 0,
                    reason VARCHAR(32) NOT NULL,
                    detected_at BIGINT NOT NULL,
                    confirmed_at BIGINT NOT NULL,
                    status VARCHAR(32) NOT NULL DEFAULT 'confirmed',
                    PRIMARY KEY (id),
                    KEY idx_low_alerts_confirmed (confirmed_at),
                    KEY idx_low_alerts_goods_confirmed (goods_key, confirmed_at),
                    KEY idx_low_alerts_shop_confirmed (shop_token, confirmed_at),
                    CONSTRAINT fk_low_alerts_goods FOREIGN KEY (goods_key) REFERENCES goods(goods_key),
                    CONSTRAINT fk_low_alerts_shop FOREIGN KEY (shop_token) REFERENCES shops(token)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
        else:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS low_price_alerts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    goods_key TEXT NOT NULL,
                    shop_token TEXT NOT NULL,
                    product_name TEXT NOT NULL,
                    old_price REAL NOT NULL DEFAULT 0,
                    new_price REAL NOT NULL,
                    stock INTEGER NOT NULL DEFAULT 0,
                    reason TEXT NOT NULL,
                    detected_at INTEGER NOT NULL,
                    confirmed_at INTEGER NOT NULL,
                    status TEXT NOT NULL DEFAULT 'confirmed'
                )
            """)
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_low_alerts_confirmed "
                "ON low_price_alerts(confirmed_at)"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_low_alerts_goods_confirmed "
                "ON low_price_alerts(goods_key,confirmed_at)"
            )


def discovery_active():
    connection = redis_client()
    if connection is None:
        return False
    try:
        return bool(connection.exists(redis_key("lock", "discovery")))
    except Exception:
        return False


def load_ranked_shops():
    now = int(time.time())
    query = """
        SELECT s.token,s.name,s.first_seen,
               metrics.min_price,metrics.focus_count,metrics.goods_count,
               alerts.last_alert
          FROM shops s
          JOIN (
                SELECT g.shop_token,
                       MIN(CASE WHEN p.stock>0 AND p.price>0 THEN p.price END) AS min_price,
                       SUM(CASE WHEN LOWER(g.name) LIKE '%%k12%%'
                                     OR LOWER(g.name) LIKE '%%plus%%'
                                     OR LOWER(g.name) LIKE '%%team%%'
                                THEN 1 ELSE 0 END) AS focus_count,
                       COUNT(*) AS goods_count
                  FROM goods g
                  LEFT JOIN (
                        SELECT source.goods_key,source.price,source.stock
                          FROM price_snapshots source
                          JOIN (
                                SELECT goods_key,MAX(id) AS latest_id
                                  FROM price_snapshots GROUP BY goods_key
                               ) latest ON latest.latest_id=source.id
                  ) p ON p.goods_key=g.goods_key
                 WHERE g.active=1
                 GROUP BY g.shop_token
          ) metrics ON metrics.shop_token=s.token
          LEFT JOIN (
                SELECT shop_token,MAX(confirmed_at) AS last_alert
                  FROM low_price_alerts
                 WHERE status='confirmed'
                 GROUP BY shop_token
          ) alerts ON alerts.shop_token=s.token
         WHERE s.active=1 AND metrics.goods_count>0
    """
    with db_connect(mapping=True, timeout=20) as connection:
        shops = [dict(row) for row in connection.execute(query).fetchall()]
    for shop in shops:
        shop["min_price"] = float(shop.get("min_price") or 10 ** 9)
        shop["focus_count"] = int(shop.get("focus_count") or 0)
        shop["first_seen"] = int(shop.get("first_seen") or 0)
        shop["last_alert"] = int(shop.get("last_alert") or 0)
    shops.sort(key=lambda shop: (
        0 if now - shop["last_alert"] <= 6 * 3600 else 1,
        0 if shop["min_price"] <= LOW_PRICE_LIMIT else 1,
        0 if now - shop["first_seen"] <= 86400 else 1,
        shop["min_price"],
        -shop["focus_count"],
        shop["token"].lower(),
    ))
    return shops


def rotation_cursor(length):
    global FALLBACK_CURSOR
    if length <= 0:
        return 0
    connection = redis_client()
    if connection is not None:
        try:
            value = int(connection.get(redis_key("sentinel", "cursor")) or 0)
            connection.set(redis_key("sentinel", "cursor"), value + 1)
            return value % length
        except Exception:
            pass
    value = FALLBACK_CURSOR
    FALLBACK_CURSOR += 1
    return value % length


def retry_tokens():
    connection = redis_client()
    if connection is not None:
        try:
            values = connection.smembers(redis_key("sentinel", "retry"))
            return {
                value.decode("utf-8", "replace")
                if isinstance(value, bytes) else str(value)
                for value in values
            }
        except Exception:
            pass
    return set(FALLBACK_RETRIES)


def mark_shop_retry(token):
    connection = redis_client()
    if connection is not None:
        try:
            retry_key = redis_key("sentinel", "retry")
            connection.sadd(retry_key, token)
            connection.expire(retry_key, 86400)
            return
        except Exception:
            pass
    FALLBACK_RETRIES.add(token)


def clear_shop_retry(token):
    connection = redis_client()
    if connection is not None:
        try:
            connection.srem(redis_key("sentinel", "retry"), token)
        except Exception:
            pass
    FALLBACK_RETRIES.discard(token)


def select_shop_batch(shops):
    if len(shops) <= BATCH_SIZE:
        return shops
    core = shops[:CORE_SHOPS]
    selected_tokens = {shop["token"] for shop in core}
    retries = retry_tokens()
    retry_shops = [
        shop for shop in shops
        if shop["token"] in retries and shop["token"] not in selected_tokens
    ][:min(6, BATCH_SIZE - len(core))]
    selected_tokens.update(shop["token"] for shop in retry_shops)
    remaining = [
        shop for shop in shops if shop["token"] not in selected_tokens
    ]
    rotating_count = BATCH_SIZE - len(core) - len(retry_shops)
    if rotating_count <= 0 or not remaining:
        return core + retry_shops
    start = (rotation_cursor(len(remaining)) * rotating_count) % len(remaining)
    rotating = [remaining[(start + offset) % len(remaining)] for offset in range(rotating_count)]
    return core + retry_shops + rotating


def shop_page(token):
    connection = redis_client()
    if connection is not None:
        try:
            return max(1, int(connection.get(
                redis_key("sentinel", "page", token)
            ) or 1))
        except Exception:
            pass
    return max(1, int(FALLBACK_PAGES.get(token, 1)))


def advance_shop_page(token, current_page, total):
    page_count = max(1, (int(total) + PAGE_SIZE - 1) // PAGE_SIZE)
    next_page = current_page + 1 if current_page < page_count else 1
    connection = redis_client()
    if connection is not None:
        try:
            page_key = redis_key("sentinel", "page", token)
            connection.set(page_key, next_page, ex=7 * 86400)
            return
        except Exception:
            pass
    FALLBACK_PAGES[token] = next_page


def fetch_fast_shop(token, page=None):
    page = page or shop_page(token)
    payload = {
        "token": token,
        "keywords": "",
        "category_id": "",
        "goods_type": "card",
        "page": page,
        "pageSize": PAGE_SIZE,
    }
    response = post_json("/shopApi/Shop/goodsList", payload, token)
    if response.get("code") != 1:
        raise RuntimeError(
            "goods API returned code {}".format(response.get("code"))
        )
    data = response.get("data") or {}
    return data.get("list") or [], int(data.get("total") or 0), page


def load_shop_state(token):
    query = """
        SELECT source.goods_key,source.price,source.market_price,
               source.stock,source.timestamp,
               previous.price AS previous_price,
               previous.stock AS previous_stock,g.last_seen
          FROM price_snapshots source
          JOIN (
                SELECT snapshots.goods_key,MAX(snapshots.id) AS latest_id
                  FROM price_snapshots snapshots
                  JOIN goods owned ON owned.goods_key=snapshots.goods_key
                 WHERE owned.shop_token=?
                 GROUP BY snapshots.goods_key
          ) latest ON latest.latest_id=source.id
          JOIN goods g ON g.goods_key=source.goods_key
          LEFT JOIN price_snapshots previous ON previous.id=(
                SELECT MAX(candidate.id)
                  FROM price_snapshots candidate
                 WHERE candidate.goods_key=source.goods_key
                   AND candidate.id<source.id
          )
    """
    with db_connect(mapping=True, timeout=20) as connection:
        rows = connection.execute(query, (token,)).fetchall()
    return {
        row["goods_key"]: {
            "price": float(row.get("price") or 0),
            "market_price": float(row.get("market_price") or 0),
            "stock": int(row.get("stock") or 0),
            "timestamp": int(row.get("timestamp") or 0),
            "previous_price": float(row.get("previous_price") or 0),
            "previous_stock": int(row.get("previous_stock") or 0),
            "last_seen": int(row.get("last_seen") or 0),
        }
        for row in rows
    }


def product_values(product):
    extension = product.get("extend") or {}
    return (
        float(product.get("price") or 0),
        float(product.get("market_price") or 0),
        int(extension.get("stock_count") or 0),
    )


def find_low_candidates(products, state):
    now = int(time.time())
    candidates = {}
    for product in products:
        name = product.get("name") or ""
        description = (product.get("description") or "")[:500]
        goods_key = product.get("goods_key") or ""
        if not goods_key or not is_target(name, description):
            continue
        price, _market_price, stock = product_values(product)
        if price <= 0 or price > LOW_PRICE_LIMIT or stock <= 0:
            continue
        previous = state.get(goods_key)
        reason = ""
        old_price = 0.0
        if previous is None:
            reason = "new-low"
        elif price < previous["price"] - 0.009:
            reason = "price-drop"
            old_price = previous["price"]
        elif previous["stock"] <= 0 < stock:
            reason = "restocked-low"
            old_price = previous["price"]
        elif (
            previous["previous_price"] > previous["price"] + 0.009
            and abs(price - previous["price"]) < 0.005
            and now - previous["last_seen"] <= RECENT_DROP_SECONDS
        ):
            reason = "recent-price-drop"
            old_price = previous["previous_price"]
        if reason:
            candidates[goods_key] = {
                "goods_key": goods_key,
                "name": name,
                "old_price": old_price,
                "new_price": price,
                "stock": stock,
                "reason": reason,
                "detected_at": now,
            }
    return candidates


def confirm_candidates(candidates, products):
    current = {product.get("goods_key"): product for product in products}
    confirmed = {}
    for goods_key, candidate in candidates.items():
        product = current.get(goods_key)
        if product is None:
            continue
        price, _market_price, stock = product_values(product)
        if stock > 0 and abs(price - candidate["new_price"]) < 0.005:
            confirmed[goods_key] = dict(candidate, stock=stock)
    return confirmed


def has_product_changes(products, previous_state, alerts):
    for product in products:
        name = product.get("name") or ""
        description = (product.get("description") or "")[:500]
        goods_key = product.get("goods_key") or ""
        if not goods_key or not is_target(name, description):
            continue
        price, market_price, stock = product_values(product)
        previous = previous_state.get(goods_key)
        if (
            previous is None
            or abs(price - previous["price"]) >= 0.005
            or abs(market_price - previous["market_price"]) >= 0.005
            or stock != previous["stock"]
            or goods_key in alerts
        ):
            return True
    return False


def store_fast_products(token, products, alerts, previous_state=None):
    now = int(time.time())
    stored = 0
    previous_state = previous_state or {}
    with db_connect(mapping=True, timeout=30) as connection:
        connection.execute(
            "UPDATE shops SET last_seen=?,active=1 WHERE token=?", (now, token)
        )
        for product in products:
            name = product.get("name") or ""
            description = (product.get("description") or "")[:500]
            goods_key = product.get("goods_key") or ""
            if not goods_key or not is_target(name, description):
                continue
            category = product.get("category") or {}
            price, market_price, stock = product_values(product)
            previous = previous_state.get(goods_key)
            changed = (
                previous is None
                or abs(price - previous["price"]) >= 0.005
                or abs(market_price - previous["market_price"]) >= 0.005
                or stock != previous["stock"]
                or goods_key in alerts
            )
            if not changed:
                continue
            connection.execute("""
                INSERT INTO goods(
                    goods_key,shop_token,name,link,image,category,
                    first_seen,last_seen,active
                ) VALUES(?,?,?,?,?,?,?,?,1)
                ON CONFLICT(goods_key) DO UPDATE SET
                    shop_token=excluded.shop_token,name=excluded.name,
                    link=excluded.link,image=excluded.image,
                    category=excluded.category,last_seen=excluded.last_seen,active=1
            """, (
                goods_key, token, name, product.get("link") or "",
                product.get("image") or "", category.get("name") or "",
                now, now,
            ))
            connection.execute("""
                INSERT INTO price_snapshots(
                    goods_key,price,market_price,stock,timestamp
                ) VALUES(?,?,?,?,?)
                ON CONFLICT(goods_key,timestamp) DO UPDATE SET
                    price=excluded.price,market_price=excluded.market_price,
                    stock=excluded.stock
            """, (goods_key, price, market_price, stock, now))
            stored += 1

        for goods_key, alert in alerts.items():
            existing = connection.execute(
                "SELECT id FROM low_price_alerts WHERE goods_key=? "
                "AND new_price=? AND confirmed_at>=? LIMIT 1",
                (goods_key, alert["new_price"], now - 1800),
            ).fetchone()
            if existing:
                continue
            connection.execute("""
                INSERT INTO low_price_alerts(
                    goods_key,shop_token,product_name,old_price,new_price,
                    stock,reason,detected_at,confirmed_at,status
                ) VALUES(?,?,?,?,?,?,?,?,?,'confirmed')
            """, (
                goods_key, token, alert["name"], alert["old_price"],
                alert["new_price"], alert["stock"], alert["reason"],
                alert["detected_at"], now,
            ))
    bump_data_version()
    return stored


def update_state(started_at, checked, stored, candidates, confirmed, errors, message):
    connection = redis_client()
    if connection is None:
        return
    state_key = redis_key("sentinel", "state")
    try:
        connection.hset(state_key, mapping={
            "last_cycle_started": int(started_at),
            "last_cycle_finished": int(time.time()),
            "shops_checked": int(checked),
            "goods_stored": int(stored),
            "candidates": int(candidates),
            "confirmed": int(confirmed),
            "errors": int(errors),
            "message": (message or "")[:300],
        })
        connection.expire(state_key, 86400)
    except Exception:
        pass


def run_cycle():
    started = time.time()
    checked = stored = candidate_count = confirmed_count = errors = 0
    if platform_cooldown_remaining() > 0:
        message = "platform cooldown active; sentinel sent no requests"
        update_state(started, 0, 0, 0, 0, 0, message)
        print(message, flush=True)
        return
    if discovery_active():
        message = "discovery active; sentinel yielded this cycle"
        update_state(started, 0, 0, 0, 0, 0, message)
        print(message, flush=True)
        return

    shops = select_shop_batch(load_ranked_shops())
    for shop in shops:
        if STOP_REQUESTED.is_set() or platform_cooldown_remaining() > 0:
            break
        token = shop["token"]
        try:
            with distributed_lock(
                "shop:{}".format(token), ttl=SHOP_LOCK_TTL, wait=0
            ) as shop_acquired:
                if not shop_acquired:
                    mark_shop_retry(token)
                    continue
                state = load_shop_state(token)
                products, total, page = fetch_fast_shop(token)
                advance_shop_page(token, page, total)
                checked += 1
                candidates = find_low_candidates(products, state)
                candidate_count += len(candidates)
                confirmed = {}
                if candidates and not STOP_REQUESTED.wait(RECHECK_SECONDS):
                    verify_products, _verify_total, _verify_page = fetch_fast_shop(
                        token, page=page
                    )
                    confirmed = confirm_candidates(candidates, verify_products)
                    confirmed_count += len(confirmed)
                    products = verify_products
                if has_product_changes(products, state, confirmed):
                    with distributed_lock(
                        "db-write", ttl=180, wait=DB_WRITE_LOCK_WAIT
                    ) as write_acquired:
                        if not write_acquired:
                            raise RuntimeError("database writer lock timed out")
                        stored += store_fast_products(
                            token, products, confirmed, previous_state=state
                        )
                clear_shop_retry(token)
                print(
                    "sentinel {} page {}: {} products ({} total), {} confirmed alerts".format(
                        token, page, len(products), total, len(confirmed)
                    ),
                    flush=True,
                )
        except PlatformCooldown as exc:
            errors += 1
            mark_shop_retry(token)
            print("sentinel paused: {}".format(exc), file=sys.stderr, flush=True)
            break
        except Exception as exc:
            errors += 1
            mark_shop_retry(token)
            print(
                "sentinel {} ERROR {}".format(token, exc),
                file=sys.stderr,
                flush=True,
            )
    message = "checked {} shops, stored {} products, confirmed {} low alerts".format(
        checked, stored, confirmed_count
    )
    update_state(
        started, checked, stored, candidate_count, confirmed_count, errors, message
    )
    print("sentinel cycle complete: {}".format(message), flush=True)


def main():
    ensure_schema()
    while not STOP_REQUESTED.is_set():
        cycle_started = time.monotonic()
        try:
            with distributed_lock(
                "sentinel", ttl=max(180, CYCLE_SECONDS * 3), wait=0,
                auto_renew=True,
            ) as acquired:
                if acquired:
                    run_cycle()
        except Exception as exc:
            update_state(time.time(), 0, 0, 0, 0, 1, str(exc))
            print("sentinel cycle failed: {}".format(exc), file=sys.stderr, flush=True)
        remaining = max(5.0, CYCLE_SECONDS - (time.monotonic() - cycle_started))
        STOP_REQUESTED.wait(remaining)
    return 0


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)
    raise SystemExit(main())
