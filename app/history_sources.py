#!/usr/bin/env python3
"""Low-impact discovery from public URL indexes.

These sources are queried instead of the merchant platform.  They only return
URLs that public crawlers have already observed; ownership and current GPT
inventory are verified later by the bounded platform discovery queue.
"""
import gzip
import json
import os
import re
import ssl
import time
from pathlib import Path
from urllib.parse import urlencode, unquote
from urllib.request import Request, urlopen


COLLINFO_URL = "https://index.commoncrawl.org/collinfo.json"
WAYBACK_CDX_URL = "https://web.archive.org/cdx/search/cdx"
URLSCAN_SEARCH_URL = "https://urlscan.io/api/v1/search/"
SOURCEGRAPH_SEARCH_URL = "https://sourcegraph.com/.api/search/stream"
SHOP_TOKEN_RE = re.compile(
    r"^https?://pay\.ldxp\.cn/shop/([A-Za-z0-9][A-Za-z0-9._-]{1,63})/?(?:\?.*)?$",
    re.I,
)
ITEM_KEY_RE = re.compile(
    r"^https?://pay\.ldxp\.cn/item/([A-Za-z0-9_-]{2,64})/?(?:\?.*)?$",
    re.I,
)


def _read_response(response):
    raw = response.read()
    if response.headers.get("Content-Encoding", "").lower() == "gzip" or raw.startswith(b"\x1f\x8b"):
        raw = gzip.decompress(raw)
    return raw


def _read_json_url(url, user_agent, timeout):
    request = Request(
        url,
        headers={"User-Agent": user_agent, "Accept": "application/json,text/plain"},
    )
    with urlopen(request, timeout=timeout, context=ssl.create_default_context()) as response:
        return json.loads(_read_response(response).decode("utf-8", "replace"))


def _read_text_url(url, user_agent, timeout):
    request = Request(
        url,
        headers={"User-Agent": user_agent, "Accept": "application/json,text/plain"},
    )
    with urlopen(request, timeout=timeout, context=ssl.create_default_context()) as response:
        return _read_response(response).decode("utf-8", "replace")


def _load_state(state_file):
    try:
        with open(state_file, encoding="utf-8") as handle:
            value = json.load(handle)
            return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def _save_state(state_file, state):
    path = Path(state_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    os.replace(str(temporary), str(path))


def _record_url(url, source, candidates, items):
    normalized = unquote((url or "").replace("\\/", "/")).strip()
    shop_match = SHOP_TOKEN_RE.fullmatch(normalized)
    if shop_match:
        token = shop_match.group(1)
        candidates[token] = {
            "source": source,
            "keyword": (
                "public code URL index"
                if source.startswith("sourcegraph")
                else "public historical URL index"
            ),
        }
        return
    item_match = ITEM_KEY_RE.fullmatch(normalized)
    if item_match:
        items.add(item_match.group(1))


def _wayback_urls(kind, user_agent, timeout):
    query = urlencode(
        {
            "url": "pay.ldxp.cn/{}/*".format(kind),
            "output": "json",
            "filter": "statuscode:200",
            "collapse": "urlkey",
            "fl": "original",
            "limit": "10000",
        }
    )
    rows = _read_json_url(WAYBACK_CDX_URL + "?" + query, user_agent, timeout)
    if not isinstance(rows, list):
        return []
    return [row[0] for row in rows[1:] if isinstance(row, list) and row]


def _commoncrawl_urls(api_url, kind, user_agent, timeout):
    query = urlencode(
        {
            "url": "pay.ldxp.cn/{}/*".format(kind),
            "output": "json",
            "filter": "status:200",
            "collapse": "urlkey",
        }
    )
    body = _read_text_url(api_url + "?" + query, user_agent, timeout)
    urls = []
    for line in body.splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if isinstance(row, dict) and row.get("url"):
            urls.append(row["url"])
    return urls


def _urlscan_urls(user_agent, timeout):
    query = urlencode({"q": "domain:pay.ldxp.cn", "size": "100"})
    data = _read_json_url(URLSCAN_SEARCH_URL + "?" + query, user_agent, timeout)
    urls = []
    for result in data.get("results", []) if isinstance(data, dict) else []:
        page = result.get("page") or {}
        task = result.get("task") or {}
        for value in (page.get("url"), task.get("url")):
            if value:
                urls.append(value)
    return urls


def _sourcegraph_urls(kind, user_agent, timeout, relevant=False):
    search = "context:global count:all pay.ldxp.cn/{}/".format(kind)
    if relevant and kind == "shop":
        search += " (GPT|ChatGPT|OpenAI|K12|PLUS) patternType:regexp"
    query = urlencode(
        {
            "q": search,
            "v": "V3",
        }
    )
    body = _read_text_url(
        SOURCEGRAPH_SEARCH_URL + "?" + query, user_agent, timeout
    )
    body = unquote(body.replace("\\/", "/"))
    if kind == "shop":
        values = re.findall(
            r"(?:https?://)?pay\.ldxp\.cn/shop/"
            r"([A-Za-z0-9][A-Za-z0-9._-]{1,63})",
            body,
            re.I,
        )
    else:
        values = re.findall(
            r"(?:https?://)?pay\.ldxp\.cn/item/"
            r"([A-Za-z0-9_-]{2,64})",
            body,
            re.I,
        )
    return ["https://pay.ldxp.cn/{}/{}".format(kind, value) for value in values]


def discover_history_urls(
    state_file,
    user_agent,
    timeout=30,
    commoncrawl_batch=12,
    rescan_seconds=86400,
    request_gap=0.75,
):
    """Return historical shop candidates and item keys with incremental state."""
    now = int(time.time())
    state = _load_state(state_file)
    candidates = {}
    item_keys = set()
    stats = {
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

    # Wayback's collapsed URL list changes slowly, so one daily refresh is enough.
    wayback_unavailable_until = int(state.get("wayback_unavailable_until", 0) or 0)
    if (
        now >= wayback_unavailable_until
        and now - int(state.get("wayback_last_sync", 0) or 0) >= rescan_seconds
    ):
        wayback_ok = True
        for kind in ("shop", "item"):
            try:
                time.sleep(request_gap)
                urls = _wayback_urls(kind, user_agent, timeout)
                stats["requests"] += 1
                before_shops, before_items = len(candidates), len(item_keys)
                for url in urls:
                    _record_url(url, "wayback", candidates, item_keys)
                if kind == "shop":
                    stats["wayback_shops"] += len(candidates) - before_shops
                else:
                    stats["wayback_items"] += len(item_keys) - before_items
            except Exception:
                stats["errors"] += 1
                wayback_ok = False
        if wayback_ok:
            state["wayback_last_sync"] = now
            state.pop("wayback_unavailable_until", None)
        else:
            # Some server networks cannot route to web.archive.org.  A weekly
            # retry avoids adding two long timeouts to every 30-minute run.
            state["wayback_unavailable_until"] = now + 7 * 86400

    if now - int(state.get("urlscan_last_sync", 0) or 0) >= rescan_seconds:
        try:
            time.sleep(request_gap)
            urls = _urlscan_urls(user_agent, timeout)
            stats["requests"] += 1
            before_shops, before_items = len(candidates), len(item_keys)
            for url in urls:
                _record_url(url, "urlscan", candidates, item_keys)
            stats["urlscan_shops"] = len(candidates) - before_shops
            stats["urlscan_items"] = len(item_keys) - before_items
            state["urlscan_last_sync"] = now
        except Exception:
            stats["errors"] += 1

    sourcegraph_unavailable_until = int(
        state.get("sourcegraph_unavailable_until", 0) or 0
    )
    if (
        now >= sourcegraph_unavailable_until
        and now - int(state.get("sourcegraph_last_sync", 0) or 0)
        >= rescan_seconds
    ):
        sourcegraph_ok = True
        for kind in ("shop", "item"):
            try:
                time.sleep(request_gap)
                urls = _sourcegraph_urls(kind, user_agent, timeout)
                stats["requests"] += 1
                before_shops, before_items = len(candidates), len(item_keys)
                for url in urls:
                    _record_url(url, "sourcegraph", candidates, item_keys)
                if kind == "shop":
                    stats["sourcegraph_shops"] += len(candidates) - before_shops
                else:
                    stats["sourcegraph_items"] += len(item_keys) - before_items
            except Exception:
                stats["errors"] += 1
                sourcegraph_ok = False
        if sourcegraph_ok:
            try:
                time.sleep(request_gap)
                urls = _sourcegraph_urls(
                    "shop", user_agent, timeout, relevant=True
                )
                stats["requests"] += 1
                relevant_tokens = set()
                for url in urls:
                    match = SHOP_TOKEN_RE.fullmatch(url)
                    if match:
                        relevant_tokens.add(match.group(1))
                    _record_url(
                        url, "sourcegraph:gpt-context", candidates, item_keys
                    )
                stats["sourcegraph_relevant"] = len(relevant_tokens)
            except Exception:
                stats["errors"] += 1
        if sourcegraph_ok:
            state["sourcegraph_last_sync"] = now
            state.pop("sourcegraph_unavailable_until", None)
        else:
            state["sourcegraph_unavailable_until"] = now + 6 * 3600

    try:
        time.sleep(request_gap)
        indexes = _read_json_url(COLLINFO_URL, user_agent, timeout)
        stats["requests"] += 1
        indexes = [
            {"id": row.get("id", ""), "api": row.get("cdx-api", "")}
            for row in indexes
            if isinstance(row, dict) and row.get("id") and row.get("cdx-api")
        ]
    except Exception:
        indexes = []
        stats["errors"] += 1

    scanned = set(state.get("commoncrawl_scanned", []))
    pending = [row for row in indexes if row["id"] not in scanned]
    selected = pending[:commoncrawl_batch]
    if not selected and indexes:
        last_rescan = int(state.get("commoncrawl_last_rescan", 0) or 0)
        if now - last_rescan >= rescan_seconds:
            selected = indexes[: min(3, len(indexes))]
            state["commoncrawl_last_rescan"] = now

    for index in selected:
        index_ok = True
        stats["commoncrawl_indexes"] += 1
        for kind in ("shop", "item"):
            try:
                time.sleep(request_gap)
                urls = _commoncrawl_urls(index["api"], kind, user_agent, timeout)
                stats["requests"] += 1
                before_shops, before_items = len(candidates), len(item_keys)
                for url in urls:
                    _record_url(
                        url,
                        "commoncrawl:{}".format(index["id"]),
                        candidates,
                        item_keys,
                    )
                if kind == "shop":
                    stats["commoncrawl_shops"] += len(candidates) - before_shops
                else:
                    stats["commoncrawl_items"] += len(item_keys) - before_items
            except Exception:
                stats["errors"] += 1
                index_ok = False
        if index_ok:
            scanned.add(index["id"])

    state["commoncrawl_scanned"] = sorted(scanned)
    state["updated_at"] = now
    _save_state(state_file, state)
    return candidates, sorted(item_keys), stats
