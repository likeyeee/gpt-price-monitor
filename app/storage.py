#!/usr/bin/env python3
"""Database compatibility helpers for SQLite development and MySQL production."""
import os
import re
import sqlite3


DB_PATH = os.environ.get(
    "GPT_MONITOR_DB",
    os.path.expanduser("~/.hermes/gpt_plus_monitor.db"),
)
DB_BACKEND = os.environ.get("GPT_DB_BACKEND", "sqlite").strip().lower()

try:
    import pymysql
    from pymysql import err as pymysql_err
except ImportError:  # SQLite remains usable in local development.
    pymysql = None
    pymysql_err = None


DB_ERRORS = (sqlite3.Error,)
if pymysql_err is not None:
    DB_ERRORS += (pymysql_err.MySQLError,)


class CompatRow(dict):
    """Dictionary row that also supports SQLite-style numeric indexes."""

    def __getitem__(self, key):
        if isinstance(key, int):
            return tuple(self.values())[key]
        return super().__getitem__(key)


def is_mysql():
    return DB_BACKEND == "mysql"


def _mysql_sql(sql):
    """Translate the small SQLite SQL subset used by this project."""
    sql = re.sub(r"\bINSERT\s+OR\s+IGNORE\b", "INSERT IGNORE", sql, flags=re.I)
    sql = re.sub(r"\s+COLLATE\s+NOCASE\b", "", sql, flags=re.I)
    sql = re.sub(
        r"\bON\s+CONFLICT\s*\([^)]*\)\s+DO\s+UPDATE\s+SET\b",
        "ON DUPLICATE KEY UPDATE",
        sql,
        flags=re.I | re.S,
    )
    sql = re.sub(r"\bexcluded\.([A-Za-z_][A-Za-z0-9_]*)", r"VALUES(\1)", sql, flags=re.I)
    if re.search(r"\bON\s+DUPLICATE\s+KEY\s+UPDATE\b", sql, re.I):
        for table in (
            "shops",
            "goods",
            "discovery_candidates",
            "discovery_item_links",
            "discovery_keywords",
        ):
            sql = re.sub(r"\b{}\.".format(table), "", sql, flags=re.I)
    return sql.replace("?", "%s")


class MySQLCursor:
    def __init__(self, cursor, mapping=False):
        self._cursor = cursor
        self._mapping = mapping

    @property
    def lastrowid(self):
        return self._cursor.lastrowid

    @property
    def rowcount(self):
        return self._cursor.rowcount

    def execute(self, sql, params=None):
        self._cursor.execute(_mysql_sql(sql), params or ())
        return self

    def executemany(self, sql, params):
        self._cursor.executemany(_mysql_sql(sql), list(params))
        return self

    def _convert(self, row):
        if row is None or not self._mapping:
            return row
        return CompatRow(row)

    def fetchone(self):
        return self._convert(self._cursor.fetchone())

    def fetchall(self):
        return [self._convert(row) for row in self._cursor.fetchall()]

    def close(self):
        self._cursor.close()

    def __iter__(self):
        while True:
            row = self.fetchone()
            if row is None:
                break
            yield row


class MySQLConnection:
    def __init__(self, connection, mapping=False):
        self._connection = connection
        self._mapping = mapping

    def cursor(self):
        return MySQLCursor(self._connection.cursor(), self._mapping)

    def execute(self, sql, params=None):
        cursor = self.cursor()
        return cursor.execute(sql, params)

    def executemany(self, sql, params):
        cursor = self.cursor()
        return cursor.executemany(sql, params)

    def commit(self):
        self._connection.commit()

    def rollback(self):
        self._connection.rollback()

    def close(self):
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            if exc_type is None:
                self.commit()
            else:
                self.rollback()
        finally:
            self.close()


def connect(mapping=False, timeout=10):
    """Open a backend connection using environment-only credentials."""
    if not is_mysql():
        connection = sqlite3.connect(DB_PATH, timeout=timeout)
        if mapping:
            connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout={}".format(int(timeout * 1000)))
        return connection

    if pymysql is None:
        raise RuntimeError("PyMySQL is required when GPT_DB_BACKEND=mysql")
    options = {
        "user": os.environ.get("GPT_MYSQL_USER", "gpt_monitor"),
        "password": os.environ.get("GPT_MYSQL_PASSWORD", ""),
        "database": os.environ.get("GPT_MYSQL_DATABASE", "gpt_monitor"),
        "charset": "utf8mb4",
        "autocommit": False,
        "connect_timeout": timeout,
        "read_timeout": max(timeout, int(os.environ.get("GPT_MYSQL_IO_TIMEOUT", "30"))),
        "write_timeout": max(timeout, int(os.environ.get("GPT_MYSQL_IO_TIMEOUT", "30"))),
    }
    conversions = pymysql.converters.conversions.copy()
    conversions[pymysql.constants.FIELD_TYPE.DECIMAL] = float
    conversions[pymysql.constants.FIELD_TYPE.NEWDECIMAL] = float
    options["conv"] = conversions
    socket_path = os.environ.get("GPT_MYSQL_SOCKET", "/tmp/mysql.sock")
    if socket_path:
        options["unix_socket"] = socket_path
    else:
        options["host"] = os.environ.get("GPT_MYSQL_HOST", "127.0.0.1")
        options["port"] = int(os.environ.get("GPT_MYSQL_PORT", "3306"))
    if mapping:
        options["cursorclass"] = pymysql.cursors.DictCursor
    return MySQLConnection(pymysql.connect(**options), mapping=mapping)


def table_columns(connection, table):
    if not is_mysql():
        return {row[1] for row in connection.execute("PRAGMA table_info({})".format(table))}
    rows = connection.execute(
        "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?",
        (table,),
    ).fetchall()
    return {row[0] for row in rows}
