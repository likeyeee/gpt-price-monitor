#!/usr/bin/env python3
"""Anti-detection request utilities with proxy pool and rotating headers."""
import json
import os
import random
import ssl
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError


# ── Proxy Pool ──────────────────────────────────────────────────────────────
PROXY_POOL = []

def _load_proxy_pool():
    global PROXY_POOL
    env = os.environ.get("GPT_PROXY_POOL", "").strip()
    if env:
        for item in env.split(","):
            item = item.strip()
            if item:
                PROXY_POOL.append(item if item.startswith("http") else f"http://{item}")
    proxy_file = os.path.expanduser("~/.config/gpt-proxies.txt")
    if os.path.exists(proxy_file):
        with open(proxy_file, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#"):
                    PROXY_POOL.append(line if line.startswith("http") else f"http://{line}")
    return PROXY_POOL

_load_proxy_pool()

# ── Rotating User-Agents ───────────────────────────────────────────────────
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36 Edg/125.0.2535.79",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:127.0) Gecko/20100101 Firefox/127.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14.5; rv:127.0) Gecko/20100101 Firefox/127.0",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (iPad; CPU OS 17_5_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36 OPR/112.0.0.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Safari/605.1.15",
]

ACCEPT_LANGUAGES = [
    "zh-CN,zh;q=0.9,en;q=0.8",
    "zh-CN,zh;q=0.9,en-US;q=0.8,en;q=0.7",
    "en-US,en;q=0.9,zh-CN;q=0.8",
    "zh-TW,zh;q=0.9,en;q=0.8",
    "ja-JP,ja;q=0.9,zh-CN;q=0.8,en;q=0.7",
]

ACCEPT_HEADERS = [
    "application/json, text/plain, */*",
    "application/json, text/javascript, */*; q=0.01",
    "application/json, text/html, application/xhtml+xml, application/xml;q=0.9, */*;q=0.8",
]


def get_random_headers():
    return {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": random.choice(ACCEPT_HEADERS),
        "Accept-Language": random.choice(ACCEPT_LANGUAGES),
        "Accept-Encoding": "gzip, deflate, br",
        "DNT": "1",
        "Connection": "keep-alive",
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-origin",
        "sec-ch-ua": '"Not/A)Brand";v="8", "Chromium";v="126", "Google Chrome";v="126"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "Cache-Control": "no-cache",
        "Pragma": "no-cache",
    }


def build_request(url, data=None, headers=None, token=None):
    req_headers = get_random_headers()
    if headers:
        req_headers.update(headers)
    if token:
        req_headers["Referer"] = f"https://pay.ldxp.cn/shop/{token}"
    req = Request(url, data=data, headers=req_headers)
    if PROXY_POOL:
        proxy_url = random.choice(PROXY_POOL)
        host_port = proxy_url.replace("http://", "").replace("https://", "")
        req.set_proxy(host_port, "http")
    return req


def fetch_with_retry(url, data=None, headers=None, token=None, timeout=20, max_retries=2):
    context = ssl.create_default_context()
    encoded_data = json.dumps(data, ensure_ascii=False).encode("utf-8") if data else None
    for attempt in range(max_retries + 1):
        req = build_request(url, data=encoded_data, headers=headers, token=token)
        try:
            with urlopen(req, timeout=timeout, context=context) as response:
                raw = response.read()
                if response.headers.get("Content-Encoding", "").lower() == "gzip" or raw.startswith(b"\x1f\x8b"):
                    import gzip
                    raw = gzip.decompress(raw)
                return raw, response
        except HTTPError as exc:
            if exc.code in (403, 429, 503) and attempt < max_retries:
                time.sleep(random.uniform(1.0, 3.0) * (attempt + 1))
                continue
            raise
        except Exception:
            if attempt < max_retries:
                time.sleep(random.uniform(1.0, 2.0) * (attempt + 1))
                continue
            raise
    return None, None


def check_proxy(proxy_url, timeout=10):
    try:
        req = Request("http://httpbin.org/ip", headers={"User-Agent": random.choice(USER_AGENTS)})
        host_port = proxy_url.replace("http://", "").replace("https://", "")
        req.set_proxy(host_port, "http")
        with urlopen(req, timeout=timeout) as resp:
            return resp.getcode() == 200
    except Exception:
        return False


def get_working_proxies():
    working = []
    for proxy in PROXY_POOL:
        if check_proxy(proxy):
            working.append(proxy)
    return working


if __name__ == "__main__":
    print("Request utils loaded. Proxies:", len(PROXY_POOL))
