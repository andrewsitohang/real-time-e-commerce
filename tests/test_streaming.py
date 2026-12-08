import importlib.util
import json
import pathlib
import unittest
from types import SimpleNamespace


spec = importlib.util.spec_from_file_location(
    "cdc_stream", pathlib.Path(__file__).resolve().parents[1] / "streaming" / "stream.py"
)
stream = importlib.util.module_from_spec(spec)
spec.loader.exec_module(stream)


class KafkaContract(unittest.TestCase):
    def setUp(self):
        self.topic = "olist.ops.customers"
        self.customer = {"customer_id": "a" * 32}
        self.key = json.dumps(self.customer).encode()

    def envelope(self, op, before=None, after=None):
        return json.dumps({
            "op": op,
            "source": {"db": "operational", "schema": "ops", "table": "customers"},
            "before": before,
            "after": after,
        }).encode()

    def test_snapshots_and_mutations(self):
        row = dict(self.customer, city="Sao Paulo")
        for op in "rcu":
            with self.subTest(op=op):
                self.assertEqual(stream.parse_record(self.topic, 0, self.key, self.envelope(op, after=row)),
                                 (self.customer, op, row))
        self.assertEqual(stream.parse_record(self.topic, 0, self.key, self.envelope("d", before=self.customer)),
                         (self.customer, "d", None))
        self.assertEqual(stream.parse_record(self.topic, 0, self.key, None),
                         (self.customer, "tombstone", None))

    def test_quarantine_preserves_original_bytes(self):
        invalid = (b"null", b"\xff", b"malformed", self.envelope("c", after={"customer_id": "b" * 32}),
                   self.envelope("c", after=dict(self.customer, city="bad\0text")))
        for value in invalid:
            with self.subTest(value=value):
                row = SimpleNamespace(topic=self.topic, partition=0, offset=1, timestamp=None, key=self.key, value=value)
                record = stream.sink_record(row)
                self.assertIn("reason", record)
                self.assertEqual(record["kafka_value"], stream.bytes_base64(value))
                self.assertNotIn("operation", record)

    def test_composite_keys_and_unexpected_partition(self):
        topic = "olist.ops.order_items"
        good = json.dumps({"order_id": "a" * 32, "order_item_id": 1}).encode()
        bad = json.dumps({"order_id": "a" * 32, "order_item_id": True}).encode()
        self.assertEqual(stream.parse_record(topic, 0, good, None)[1], "tombstone")
        with self.assertRaisesRegex(ValueError, "invalid business key"):
            stream.parse_record(topic, 0, bad, None)
        with self.assertRaisesRegex(ValueError, "unexpected partition"):
            stream.parse_record(topic, 1, good, None)

    def test_escaped_nul_text_is_valid(self):
        value = self.envelope("u", after=dict(self.customer, city=r"literal \u0000"))
        self.assertEqual(stream.parse_record(self.topic, 0, self.key, value)[2]["city"], r"literal \u0000")

    def test_recovery_keeps_physical_topic_and_excludes_legacy_topic(self):
        prefix = "olist_recovery_01"
        row = SimpleNamespace(topic=f"{prefix}.ops.customers", partition=0, offset=7,
                              timestamp=None, key=self.key, value=self.envelope("r", after=self.customer))
        output = stream.sink_record(row, prefix)
        self.assertEqual((output["topic"], output["kafka_offset"], output["operation"]), (row.topic, 7, "r"))
        with self.assertRaisesRegex(ValueError, "unexpected topic"):
            stream.parse_record(self.topic, 0, self.key, None, prefix)
