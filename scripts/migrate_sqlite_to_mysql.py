#!/usr/bin/env python3
"""Repeatable, verified migration from the monitor SQLite file to MySQL."""
import argparse
import os
import sqlite3
import sys

import pymysql


TABLES = (
    "shops",
    "goods",
    "price_snapshots",
    "collection_runs",
    "discovery_candidates",
    "discovery_item_links",
    "discovery_keywords",
    "discovery_runs",
)


def mysql_connection():
    options = {
        "user": os.environ["GPT_MYSQL_USER"],
        "password": os.environ["GPT_MYSQL_PASSWORD"],
        "database": os.environ.get("GPT_MYSQL_DATABASE", "gpt_monitor"),
        "charset": "utf8mb4",
        "autocommit": False,
    }
    socket_path = os.environ.get("GPT_MYSQL_SOCKET", "/tmp/mysql.sock")
    if socket_path:
        options["unix_socket"] = socket_path
    else:
        options["host"] = os.environ.get("GPT_MYSQL_HOST", "127.0.0.1")
        options["port"] = int(os.environ.get("GPT_MYSQL_PORT", "3306"))
    return pymysql.connect(**options)


def table_columns(connection, table):
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION",
            (table,),
        )
        return [row[0] for row in cursor.fetchall()]


def migrate(sqlite_path, batch_size):
    source = sqlite3.connect(sqlite_path)
    source.row_factory = sqlite3.Row
    target = mysql_connection()
    try:
        source.execute("BEGIN")
        with target.cursor() as cursor:
            cursor.execute("SET FOREIGN_KEY_CHECKS=0")
            for table in reversed(TABLES):
                cursor.execute("TRUNCATE TABLE `{}`".format(table))
            cursor.execute("SET FOREIGN_KEY_CHECKS=1")
        target.commit()

        results = {}
        for table in TABLES:
            source_columns = [row[1] for row in source.execute("PRAGMA table_info({})".format(table))]
            target_columns = table_columns(target, table)
            columns = [column for column in source_columns if column in target_columns]
            quoted = ",".join("`{}`".format(column) for column in columns)
            placeholders = ",".join(["%s"] * len(columns))
            insert_sql = "INSERT INTO `{}` ({}) VALUES ({})".format(table, quoted, placeholders)
            if table == "price_snapshots":
                select_sql = (
                    "SELECT {columns} FROM price_snapshots p JOIN ("
                    "SELECT goods_key,timestamp,MAX(id) AS keep_id "
                    "FROM price_snapshots GROUP BY goods_key,timestamp"
                    ") d ON d.keep_id=p.id"
                ).format(columns=",".join("p.`{}`".format(column) for column in columns))
            else:
                select_sql = "SELECT {} FROM `{}`".format(",".join(columns), table)
            read_cursor = source.execute(select_sql)
            inserted = 0
            while True:
                rows = read_cursor.fetchmany(batch_size)
                if not rows:
                    break
                values = [tuple(row[column] for column in columns) for row in rows]
                with target.cursor() as write_cursor:
                    write_cursor.executemany(insert_sql, values)
                target.commit()
                inserted += len(values)
            if table == "price_snapshots":
                sqlite_raw_count = source.execute(
                    "SELECT COUNT(*) FROM price_snapshots"
                ).fetchone()[0]
                sqlite_count = source.execute(
                    "SELECT COUNT(*) FROM (SELECT 1 FROM price_snapshots "
                    "GROUP BY goods_key,timestamp)"
                ).fetchone()[0]
                print(
                    "price_snapshots: removed {} duplicate same-second rows".format(
                        sqlite_raw_count - sqlite_count
                    ),
                    flush=True,
                )
            else:
                sqlite_count = source.execute(
                    "SELECT COUNT(*) FROM `{}`".format(table)
                ).fetchone()[0]
            with target.cursor() as cursor:
                cursor.execute("SELECT COUNT(*) FROM `{}`".format(table))
                mysql_count = cursor.fetchone()[0]
            if sqlite_count != mysql_count or inserted != mysql_count:
                raise RuntimeError(
                    "count mismatch for {}: sqlite={} inserted={} mysql={}".format(
                        table, sqlite_count, inserted, mysql_count
                    )
                )
            results[table] = mysql_count
            print("{}: {} rows".format(table, mysql_count), flush=True)

        for table in ("price_snapshots", "collection_runs", "discovery_runs"):
            with target.cursor() as cursor:
                cursor.execute("SELECT COALESCE(MAX(id),0) FROM `{}`".format(table))
                max_id = int(cursor.fetchone()[0] or 0)
                if max_id:
                    cursor.execute("ALTER TABLE `{}` AUTO_INCREMENT={}".format(table, max_id + 1))
        target.commit()
        return results
    except Exception:
        target.rollback()
        raise
    finally:
        source.close()
        target.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("sqlite_path")
    parser.add_argument("--batch-size", type=int, default=1000)
    args = parser.parse_args()
    if not os.path.isfile(args.sqlite_path):
        parser.error("SQLite file does not exist: {}".format(args.sqlite_path))
    results = migrate(args.sqlite_path, max(100, args.batch_size))
    print("migration verified: {} rows total".format(sum(results.values())))
    return 0


if __name__ == "__main__":
    sys.exit(main())
