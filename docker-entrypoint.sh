#!/bin/sh
set -eu

mkdir -p /data/.cache /data/.config /data/.hermes /data/backups /run/gpt-monitor
chown app:app /data /data/.cache /data/.config /data/.hermes /data/backups /run/gpt-monitor

exec gosu app "$@"
