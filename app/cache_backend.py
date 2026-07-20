#!/usr/bin/env python3
"""Shared Redis cache, versioning, locks and polite distributed rate limits."""
import contextlib
import hashlib
import json
import os
import threading
import time
import uuid

try:
    import redis
except ImportError:
    redis = None


REDIS_URL = os.environ.get("GPT_REDIS_URL", "")
KEY_PREFIX = os.environ.get("GPT_REDIS_PREFIX", "gpt")
_CLIENT = None
_CLIENT_FAILED_AT = 0.0


def client():
    global _CLIENT, _CLIENT_FAILED_AT
    if not REDIS_URL or redis is None:
        return None
    if _CLIENT is not None:
        return _CLIENT
    if time.time() - _CLIENT_FAILED_AT < 5:
        return None
    try:
        candidate = redis.Redis.from_url(
            REDIS_URL,
            socket_connect_timeout=1,
            socket_timeout=2,
            health_check_interval=30,
        )
        candidate.ping()
        _CLIENT = candidate
    except Exception:
        _CLIENT_FAILED_AT = time.time()
        return None
    return _CLIENT


def key(*parts):
    return ":".join([KEY_PREFIX] + [str(part) for part in parts])


def data_version(fallback=None):
    connection = client()
    if connection is not None:
        version_key = key("data", "version")
        try:
            value = connection.get(version_key)
            if value is None:
                initial = str(time.time_ns())
                connection.set(version_key, initial, nx=True)
                value = connection.get(version_key) or initial.encode("ascii")
            return value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)
        except Exception:
            pass
    return str(fallback() if callable(fallback) else int(time.time()))


def bump_data_version():
    connection = client()
    if connection is None:
        return None
    try:
        return int(connection.incr(key("data", "version")))
    except Exception:
        return None


def cache_key(namespace):
    digest = hashlib.sha256(namespace.encode("utf-8")).hexdigest()
    return key("cache", digest)


def get_bytes(namespace):
    connection = client()
    if connection is None:
        return None
    try:
        return connection.get(cache_key(namespace))
    except Exception:
        return None


def set_bytes(namespace, value, ttl):
    connection = client()
    if connection is None:
        return False
    try:
        connection.setex(cache_key(namespace), int(ttl), value)
        return True
    except Exception:
        return False


@contextlib.contextmanager
def distributed_lock(name, ttl=300, wait=0, auto_renew=False):
    """Yield whether a token-owned Redis lock was acquired.

    Long-running jobs can opt into token-checked renewal. If the process dies,
    renewal stops and Redis still expires the lock after ``ttl`` seconds.
    """
    connection = client()
    if connection is None:
        yield True
        return
    lock_key = key("lock", name)
    token = uuid.uuid4().hex
    ttl = max(1, int(ttl))
    deadline = time.time() + max(0, wait)
    acquired = False
    while True:
        try:
            acquired = bool(connection.set(lock_key, token, nx=True, ex=ttl))
        except Exception:
            acquired = True
        if acquired or time.time() >= deadline:
            break
        time.sleep(0.1)
    renew_stop = threading.Event()
    renew_thread = None
    if acquired and auto_renew:
        renew_script = (
            "if redis.call('get',KEYS[1]) == ARGV[1] "
            "then return redis.call('expire',KEYS[1],ARGV[2]) else return 0 end"
        )

        def renew_owned_lock():
            interval = max(1.0, min(30.0, ttl / 3.0))
            while not renew_stop.wait(interval):
                try:
                    if not connection.eval(
                        renew_script, 1, lock_key, token, ttl
                    ):
                        return
                except Exception:
                    # Redis expiry remains the final safety net. A transient
                    # renewal failure must not make the collector hammer it.
                    continue

        renew_thread = threading.Thread(
            target=renew_owned_lock,
            name="redis-lock-renew-{}".format(name),
            daemon=True,
        )
        renew_thread.start()
    try:
        yield acquired
    finally:
        renew_stop.set()
        if renew_thread is not None:
            renew_thread.join(timeout=2)
        if acquired and connection is not None:
            script = "if redis.call('get',KEYS[1]) == ARGV[1] then return redis.call('del',KEYS[1]) else return 0 end"
            try:
                connection.eval(script, 1, lock_key, token)
            except Exception:
                pass


def redis_health():
    connection = client()
    if connection is None:
        return False
    try:
        return bool(connection.ping())
    except Exception:
        return False
