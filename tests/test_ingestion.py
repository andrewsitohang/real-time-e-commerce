import sys
import unittest
from pathlib import Path
from decimal import Decimal

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services/ingestion"))
from contract import SOURCE, TARGET, convert


class OlistContract(unittest.TestCase):
    def test_headers_match_stage(self):
        ddl = (ROOT / "sql/sqlserver/001_staging.sql").read_text()
        for name, headers in SOURCE.items():
            table = ddl.split(f"CREATE TABLE stg.{name} (")[1].split(");")[0]
            self.assertEqual(len(headers), len(TARGET[name].split()))
            for field in headers:
                self.assertIn(f"{field} nvarchar", table)

    def test_source_values(self):
        self.assertEqual(convert("zip_prefix"," 123 "), "00123")
        self.assertEqual(convert("weight_g","45.0"),45)
        self.assertEqual(convert("amount","43.50"),Decimal("43.50"))
        self.assertEqual(convert("installments","0"),0)
        self.assertIsNone(convert("approved_at",""))
        for field,value in (("price","NaN"),("amount","1.234"),("zip_prefix","ABC"),
                            ("order_item_id","0"),("order_id","unknown"),("weight_g","-1")):
            with self.subTest(field=field), self.assertRaises(ValueError):
                convert(field,value)
