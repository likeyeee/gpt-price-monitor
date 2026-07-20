#!/usr/bin/env python3
"""Run the collector, discovery and backup schedules without host cron/systemd."""
import os
import signal
import subprocess
import sys
import threading
import time


STOP = threading.Event()


def env_int(name, default, minimum=1):
    return max(minimum, int(os.environ.get(name, str(default))))


def env_flag(name, default=True):
    fallback = "1" if default else "0"
    return os.environ.get(name, fallback).strip().lower() in (
        "1", "true", "yes", "on"
    )


def stop_runner(signum, _frame):
    print("scheduler received signal {}; stopping".format(signum), flush=True)
    STOP.set()


def run_command(name, command):
    started = time.time()
    print("scheduler starting {}: {}".format(name, " ".join(command)), flush=True)
    process = subprocess.Popen(command)
    while process.poll() is None and not STOP.wait(1):
        pass
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=45)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
    code = process.returncode
    print(
        "scheduler finished {}: exit={} duration={:.1f}s".format(
            name, code, time.time() - started
        ),
        flush=True,
    )
    return code


def job_loop(name, script, interval, initial_delay):
    if STOP.wait(initial_delay):
        return
    command = [sys.executable, script]
    while not STOP.is_set():
        run_command(name, command)
        if STOP.wait(interval):
            return


def configured_jobs():
    jobs = []
    if env_flag("GPT_RUN_SCRAPER", True):
        jobs.append((
            "collector", "scrape_gpt.py",
            env_int("GPT_SCRAPE_INTERVAL_SECONDS", 600, 300),
            env_int("GPT_SCRAPE_INITIAL_DELAY_SECONDS", 30, 0),
        ))
    if env_flag("GPT_RUN_DISCOVERY", True):
        jobs.append((
            "discovery", "shop_discoverer.py",
            env_int("GPT_DISCOVERY_INTERVAL_SECONDS", 900, 300),
            env_int("GPT_DISCOVERY_INITIAL_DELAY_SECONDS", 120, 0),
        ))
    if env_flag("GPT_RUN_BACKUP", True):
        jobs.append((
            "backup", "backup_mysql.py",
            env_int("GPT_BACKUP_INTERVAL_SECONDS", 86400, 3600),
            env_int("GPT_BACKUP_INITIAL_DELAY_SECONDS", 3600, 60),
        ))
    return jobs


def main():
    signal.signal(signal.SIGTERM, stop_runner)
    signal.signal(signal.SIGINT, stop_runner)
    threads = []
    for job in configured_jobs():
        thread = threading.Thread(
            target=job_loop, args=job, name="schedule-{}".format(job[0])
        )
        thread.start()
        threads.append(thread)
    if not threads:
        print("scheduler has no enabled jobs", file=sys.stderr, flush=True)
        return 1
    print("scheduler started {} jobs".format(len(threads)), flush=True)
    while not STOP.wait(1):
        if not any(thread.is_alive() for thread in threads):
            return 1
    for thread in threads:
        thread.join(timeout=60)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
