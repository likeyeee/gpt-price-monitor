import os
import sys
import unittest
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "app"
sys.path.insert(0, str(APP))
os.environ.setdefault("GPT_DB_BACKEND", "mysql")
os.environ.setdefault("GPT_MYSQL_SOCKET", "")
os.environ.setdefault("GPT_MYSQL_HOST", "mysql")
os.environ.setdefault("GPT_MYSQL_PASSWORD", "offline-test-password")
os.environ.setdefault("GPT_REDIS_URL", "")
os.environ.setdefault("GPT_WEB_SESSION_SECRET", "offline-test-session-secret")
os.environ.setdefault("GPT_WEB_COOKIE_PATH", "/")
os.environ.setdefault("GPT_WEB_COOKIE_SECURE", "0")

import gpt_web
import job_runner
import storage


class RuntimeTests(unittest.TestCase):
    def test_index_uses_local_development_cookie_settings(self):
        client = gpt_web.app.test_client()
        response = client.get("/")
        cookie = response.headers.get("Set-Cookie", "")
        self.assertEqual(response.status_code, 200)
        self.assertIn("Path=/", cookie)
        self.assertNotIn("; Secure", cookie)
        self.assertIn(b"trend-canvas", response.data)

    def test_mysql_sql_translation(self):
        translated = storage._mysql_sql(
            "INSERT OR IGNORE INTO shops(token) VALUES(?) "
            "ON CONFLICT(token) DO UPDATE SET token=excluded.token"
        )
        self.assertIn("INSERT IGNORE", translated)
        self.assertIn("ON DUPLICATE KEY UPDATE", translated)
        self.assertIn("VALUES(token)", translated)
        self.assertIn("%s", translated)

    def test_scheduler_jobs_are_configurable(self):
        with mock.patch.dict(os.environ, {
            "GPT_RUN_SCRAPER": "1",
            "GPT_RUN_DISCOVERY": "0",
            "GPT_RUN_BACKUP": "0",
        }, clear=False):
            jobs = job_runner.configured_jobs()
        self.assertEqual([job[0] for job in jobs], ["collector"])

    def test_schema_contains_all_runtime_tables(self):
        schema = (ROOT / "deploy" / "mysql" / "init" / "001-schema.sql").read_text(
            encoding="utf-8"
        )
        for table in (
            "shops", "goods", "price_snapshots", "collection_runs",
            "discovery_candidates", "discovery_item_links",
            "discovery_keywords", "discovery_runs", "low_price_alerts",
        ):
            self.assertIn("CREATE TABLE IF NOT EXISTS {}".format(table), schema)


if __name__ == "__main__":
    unittest.main()
