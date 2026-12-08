"""Offline contracts. Database behavior is exercised separately by verify.ps1."""
import json
import os
import re
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class FoundationContracts(unittest.TestCase):
    def test_compose_model(self):
        config = subprocess.check_output(
            ["docker", "compose", "config", "--format", "json"],
            cwd=ROOT,
            env={**os.environ, "POSTGRES_PASSWORD": "test-only", "PG_HOST_PORT": "55432"},
        )
        model = json.loads(config)
        self.assertEqual(set(model["services"]), {"postgres"})
        pg = model["services"]["postgres"]
        self.assertEqual(pg["ports"][0]["host_ip"], "127.0.0.1")
        self.assertEqual(pg["ports"][0]["target"], 5432)
        self.assertIn("wal_level=logical", pg["command"])
        self.assertIn("pg_isready", pg["healthcheck"]["test"])
        mounts = {v["target"]: v for v in pg["volumes"]}
        self.assertEqual(mounts["/var/lib/postgresql/data"]["type"], "volume")
        for target in ("/project/tests", "/project/sql"):
            self.assertTrue(mounts[target]["read_only"])

    def test_migration_discovery(self):
        for database in ("operational", "warehouse"):
            files = sorted((ROOT / "sql" / database).glob("*.sql"))
            self.assertTrue(files)
            for file in files:
                self.assertRegex(file.name, r"^\d{3}_[a-z_]+\.sql$")
            self.assertTrue((ROOT / "tests" / f"{database}.sql").is_file())

    def test_business_keys_and_provenance_declared(self):
        sql = (ROOT / "sql/operational/001_foundation.sql").read_text()
        tables = dict(re.findall(r"CREATE TABLE (\w+) \((.*?)\n\);", sql, re.S))
        self.assertEqual(set(tables), {
            "customers", "sellers", "products", "orders", "order_items",
            "payments", "inventory", "inventory_movements", "refunds",
        })
        for definition in tables.values():
            self.assertIn("PRIMARY KEY", definition)
            self.assertIn("origin origin NOT NULL", definition)


if __name__ == "__main__":
    unittest.main()
