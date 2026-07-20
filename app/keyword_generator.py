#!/usr/bin/env python3
"""Dynamic keyword generation and rotation for shop discovery."""
import json
import os
import random
from pathlib import Path


# ── Base Keyword Templates ───────────────────────────────────────────────────
BASE_KEYWORDS = {
    "product_types": [
        "ChatGPT Plus", "ChatGPT Pro", "ChatGPT Team",
        "GPT-4", "GPT-4o", "GPT-4o mini",
        "Claude", "Claude Pro", "Claude API",
        "Midjourney", "Midjourney订阅",
        "OpenAI API", "OpenAI账号",
        "Codex", "GitHub Copilot",
        "GPT账号", "GPT代充", "GPT充值",
        "ChatGPT账号", "ChatGPT代充",
        "AI账号", "AI代充", "AI充值",
    ],
    "service_types": [
        "代充", "直充", "充值", "订阅",
        "账号", "成品号", "共享号", "独享号",
        "月卡", "年卡", "季卡",
        "额度", "API Key", "Token",
        "购买", "出售", "批发",
    ],
    "regions": [
        "香港", "台湾", "新加坡", "日本", "美国",
        "国内", "国外", "海外", "大陆", "境外",
    ],
    "long_tail": [
        "ChatGPT Plus 代充 月卡",
        "GPT-4 API 额度 充值",
        "OpenAI 账号 成品号 购买",
        "ChatGPT Team 订阅 共享",
        "Claude Pro 代充 充值",
        "Midjourney 订阅 充值",
        "GPT账号 购买 批发",
        "ChatGPT 共享号 月卡",
        "AI账号 代充 充值",
        "OpenAI API Key 购买",
    ],
    "platform_specific": [
        "pay.ldxp.cn", "ldxp", "发卡平台",
        "GPT商店", "AI商店", "账号商店",
    ],
}

# ── Configuration ──────────────────────────────────────────────────────────
KEYWORD_STATE_FILE = os.path.expanduser("~/.hermes/keyword_rotation_state.json")
KEYWORD_CONFIG_FILE = os.path.expanduser("~/.config/gpt-keywords.json")


def load_custom_keywords():
    if not os.path.exists(KEYWORD_CONFIG_FILE):
        return {}
    try:
        with open(KEYWORD_CONFIG_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except (json.JSONDecodeError, OSError):
        return {}


def save_custom_keywords(keywords):
    path = Path(KEYWORD_CONFIG_FILE)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(keywords, f, ensure_ascii=False, indent=2)


def load_keyword_state():
    try:
        with open(KEYWORD_STATE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {
            "used_queries": [],
            "current_index": 0,
            "total_queries": 0,
            "last_update": 0,
        }


def save_keyword_state(state):
    path = Path(KEYWORD_STATE_FILE)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)


def generate_search_queries():
    queries = set()
    custom = load_custom_keywords()

    product_types = custom.get("product_types", BASE_KEYWORDS["product_types"])
    service_types = custom.get("service_types", BASE_KEYWORDS["service_types"])
    regions = custom.get("regions", BASE_KEYWORDS["regions"])
    long_tail = custom.get("long_tail", BASE_KEYWORDS["long_tail"])
    platform_specific = custom.get("platform_specific", BASE_KEYWORDS["platform_specific"])

    # Combination 1: Product + Service
    for product in product_types:
        for service in service_types:
            queries.add('site:pay.ldxp.cn/shop "{}" "{}"'.format(product, service))
            queries.add('site:pay.ldxp.cn/shop {} {}'.format(product, service))

    # Combination 2: Product + Region
    for product in product_types:
        for region in regions:
            queries.add('site:pay.ldxp.cn/shop "{}" "{}"'.format(product, region))
            queries.add('site:pay.ldxp.cn/shop {} {}'.format(product, region))

    # Combination 3: Long-tail keywords
    for keyword in long_tail:
        queries.add('site:pay.ldxp.cn/shop "{}"'.format(keyword))
        queries.add('site:pay.ldxp.cn/shop {}'.format(keyword))

    # Combination 4: Platform specific
    for keyword in platform_specific:
        queries.add('site:pay.ldxp.cn/shop "{}"'.format(keyword))
        queries.add('site:pay.ldxp.cn/shop {}'.format(keyword))

    # Combination 5: Direct shop links
    queries.add('inurl:pay.ldxp.cn/shop')
    queries.add('"pay.ldxp.cn/shop/"')
    queries.add('"pay.ldxp.cn/item/"')

    # Combination 6: Generic GPT searches
    queries.add('site:pay.ldxp.cn/shop "GPT"')
    queries.add('site:pay.ldxp.cn/shop "ChatGPT"')
    queries.add('site:pay.ldxp.cn/shop "OpenAI"')
    queries.add('site:pay.ldxp.cn/shop "Claude"')
    queries.add('site:pay.ldxp.cn/shop "AI"')

    return list(queries)


def get_next_keywords(batch_size=16):
    all_queries = generate_search_queries()
    state = load_keyword_state()

    random.seed(state.get("current_index", 0))
    shuffled = all_queries.copy()
    random.shuffle(shuffled)

    start = state.get("current_index", 0) % len(shuffled)
    selected = []
    for i in range(batch_size):
        idx = (start + i) % len(shuffled)
        selected.append(shuffled[idx])

    state["current_index"] = (start + batch_size) % len(shuffled)
    state["total_queries"] = len(shuffled)
    save_keyword_state(state)

    return selected


def get_base_queries():
    return get_next_keywords(batch_size=16)


def add_custom_keywords(product_types=None, service_types=None, regions=None, long_tail=None):
    custom = load_custom_keywords()

    if product_types:
        custom.setdefault("product_types", []).extend(product_types)
    if service_types:
        custom.setdefault("service_types", []).extend(service_types)
    if regions:
        custom.setdefault("regions", []).extend(regions)
    if long_tail:
        custom.setdefault("long_tail", []).extend(long_tail)

    save_custom_keywords(custom)
    return custom


if __name__ == "__main__":
    queries = generate_search_queries()
    print("Generated {} search queries".format(len(queries)))
    print("Sample queries:")
    for i, query in enumerate(queries[:10], 1):
        print("  {}. {}".format(i, query))

    next_batch = get_next_keywords(batch_size=5)
    print("\nNext batch ({} queries):".format(len(next_batch)))
    for i, query in enumerate(next_batch, 1):
        print("  {}. {}".format(i, query))
