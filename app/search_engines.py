#!/usr/bin/env python3
"""Extended search engines for shop discovery."""
import html
import json
import os
import re
import ssl
import time
from urllib.error import HTTPError
from urllib.parse import quote_plus, unquote
from urllib.request import Request, urlopen

import requests
from bs4 import BeautifulSoup


UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
SEARCH_GAP = 2.0
EXTERNAL_SEARCH_TIMEOUT = 10


def read_response(response):
    raw = response.read()
    if response.headers.get("Content-Encoding", "").lower() == "gzip" or raw.startswith(b"\x1f\x8b"):
        import gzip
        raw = gzip.decompress(raw)
    return raw


def parse_search_body(body, query, source):
    body = unquote(unquote(html.unescape(body))).replace(r"\/", "/")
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


# ── Google Custom Search API ────────────────────────────────────────────────
def search_google(query):
    """Search using Google Custom Search API."""
    api_key = os.environ.get("GPT_GOOGLE_API_KEY", "")
    cx = os.environ.get("GPT_GOOGLE_CX", "")

    if not api_key or not cx:
        print("Google API key or CX not configured", file=__import__("sys").stderr)
        return {}

    url = "https://www.googleapis.com/customsearch/v1"
    params = {
        "key": api_key,
        "cx": cx,
        "q": query,
        "num": 10,
    }

    try:
        time.sleep(SEARCH_GAP)
        response = requests.get(url, params=params, timeout=EXTERNAL_SEARCH_TIMEOUT)
        response.raise_for_status()
        data = response.json()

        found = {}
        for item in data.get("items", []):
            link = item.get("link", "")
            match = re.search(r"pay\.ldxp\.cn/shop/([A-Za-z0-9._-]+)", link)
            if match:
                token = match.group(1)
                found[token] = {"source": "google", "keyword": query}
        return found
    except Exception as e:
        print("Google search error: {}".format(e), file=__import__("sys").stderr)
        return {}


# ── DuckDuckGo Search ───────────────────────────────────────────────────────
def search_duckduckgo(query):
    """Search using DuckDuckGo HTML interface."""
    url = "https://html.duckduckgo.com/html/"
    params = {"q": query}
    headers = {
        "User-Agent": UA,
        "Accept": "text/html",
        "Accept-Language": "en-US,en;q=0.9",
    }

    try:
        time.sleep(SEARCH_GAP)
        response = requests.get(url, params=params, headers=headers, timeout=EXTERNAL_SEARCH_TIMEOUT)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "html.parser")

        found = {}
        for result in soup.find_all("a", class_="result__a"):
            link = result.get("href", "")
            match = re.search(r"pay\.ldxp\.cn/shop/([A-Za-z0-9._-]+)", link)
            if match:
                token = match.group(1)
                found[token] = {"source": "duckduckgo", "keyword": query}
        return found
    except Exception as e:
        print("DuckDuckGo search error: {}".format(e), file=__import__("sys").stderr)
        return {}


# ── Yandex Search ───────────────────────────────────────────────────────────
def search_yandex(query):
    """Search using Yandex."""
    url = "https://yandex.com/search/"
    params = {"text": query}
    headers = {
        "User-Agent": UA,
        "Accept-Language": "en-US,en;q=0.9",
        "Accept": "text/html",
    }

    try:
        time.sleep(SEARCH_GAP)
        response = requests.get(url, params=params, headers=headers, timeout=EXTERNAL_SEARCH_TIMEOUT)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "html.parser")

        found = {}
        for link in soup.find_all("a", href=True):
            href = link["href"]
            match = re.search(r"pay\.ldxp\.cn/shop/([A-Za-z0-9._-]+)", href)
            if match:
                token = match.group(1)
                found[token] = {"source": "yandex", "keyword": query}
        return found
    except Exception as e:
        print("Yandex search error: {}".format(e), file=__import__("sys").stderr)
        return {}


# ── Search Engine Registry ──────────────────────────────────────────────────
SEARCH_ENGINES = {
    "bing": search_bing,
    "baidu": search_baidu,
    "sogou": search_sogou,
    "so360": search_so360,
    "google": search_google,
    "duckduckgo": search_duckduckgo,
    "yandex": search_yandex,
}


def get_available_engines():
    """Return list of available search engines."""
    available = []
    for name, func in SEARCH_ENGINES.items():
        if name == "google":
            if os.environ.get("GPT_GOOGLE_API_KEY") and os.environ.get("GPT_GOOGLE_CX"):
                available.append(name)
        else:
            available.append(name)
    return available


def run_search(name, query, page=None):
    """Run a single search engine query."""
    func = SEARCH_ENGINES.get(name)
    if not func:
        return {}

    try:
        if name == "bing" and page is not None:
            return func(query, page)
        return func(query)
    except Exception as e:
        print("{} search failed: {}".format(name, e), file=__import__("sys").stderr)
        return {}


if __name__ == "__main__":
    print("Available search engines:", get_available_engines())
    test_query = "site:pay.ldxp.cn/shop ChatGPT Plus"
    print("\nTesting with query:", test_query)

    for engine in ["bing", "duckduckgo"]:
        print("\nTesting {}...".format(engine))
        try:
            result = run_search(engine, test_query)
            print("  Found {} shops".format(len(result)))
            for token in list(result.keys())[:3]:
                print("    - {}".format(token))
        except Exception as e:
            print("  Error: {}".format(e))
