#!/usr/bin/env python3
"""Create a private, compressed, transaction-consistent MySQL backup."""
import datetime
import gzip
import os
import shutil
import subprocess
import sys
from pathlib import Path


BACKUP_ROOT = Path(os.environ.get("GPT_MYSQL_BACKUP_ROOT", "/data/backups")).resolve()
BACKUP_DIR = Path(
    os.environ.get("GPT_MYSQL_BACKUP_DIR", str(BACKUP_ROOT / "mysql-daily"))
).resolve()
RETENTION_FILES = max(7, int(os.environ.get("GPT_MYSQL_BACKUP_RETENTION", "14")))


def main():
    if BACKUP_DIR != BACKUP_ROOT and BACKUP_ROOT not in BACKUP_DIR.parents:
        raise RuntimeError("backup directory must stay below GPT_MYSQL_BACKUP_ROOT")
    BACKUP_DIR.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(BACKUP_DIR, 0o700)
    timestamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    final_path = BACKUP_DIR / ("gpt_monitor-{}.sql.gz".format(timestamp))
    temporary_path = final_path.with_suffix(final_path.suffix + ".tmp")
    environment = os.environ.copy()
    environment["MYSQL_PWD"] = os.environ["GPT_MYSQL_PASSWORD"]
    executable = shutil.which("mysqldump")
    if not executable:
        raise RuntimeError("mysqldump is not installed")
    command = [
        executable,
        "--user={}".format(os.environ.get("GPT_MYSQL_USER", "gpt_monitor")),
        "--single-transaction",
        "--quick",
        "--skip-lock-tables",
        "--skip-triggers",
        "--hex-blob",
        "--default-character-set=utf8mb4",
        os.environ.get("GPT_MYSQL_DATABASE", "gpt_monitor"),
    ]
    socket_path = os.environ.get("GPT_MYSQL_SOCKET", "")
    if socket_path:
        command[1:1] = ["--protocol=socket", "--socket={}".format(socket_path)]
    else:
        command[1:1] = [
            "--protocol=tcp",
            "--host={}".format(os.environ.get("GPT_MYSQL_HOST", "127.0.0.1")),
            "--port={}".format(os.environ.get("GPT_MYSQL_PORT", "3306")),
        ]
    try:
        with open(temporary_path, "wb") as raw_file:
            with gzip.GzipFile(fileobj=raw_file, mode="wb", compresslevel=6) as archive:
                process = subprocess.Popen(
                    command,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    env=environment,
                )
                while True:
                    chunk = process.stdout.read(1024 * 1024)
                    if not chunk:
                        break
                    archive.write(chunk)
                process.stdout.close()
                return_code = process.wait(timeout=900)
                error_output = process.stderr.read()
                process.stderr.close()
            raw_file.flush()
            os.fsync(raw_file.fileno())
        if return_code:
            raise RuntimeError(
                "mysqldump failed: {}".format(
                    error_output.decode("utf-8", "replace")[:500]
                )
            )
        if temporary_path.stat().st_size < 256:
            raise RuntimeError("backup is unexpectedly small")
        os.chmod(temporary_path, 0o600)
        os.replace(temporary_path, final_path)
    except Exception:
        try:
            temporary_path.unlink()
        except FileNotFoundError:
            pass
        raise

    backups = sorted(
        BACKUP_DIR.glob("gpt_monitor-*.sql.gz"),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )
    for old_path in backups[RETENTION_FILES:]:
        if old_path.resolve().parent == BACKUP_DIR:
            old_path.unlink()
    print("backup={} bytes={}".format(final_path, final_path.stat().st_size))
    return 0


if __name__ == "__main__":
    sys.exit(main())
