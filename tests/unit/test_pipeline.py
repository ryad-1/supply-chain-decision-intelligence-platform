import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.ingestion.streaming import replay_orders as replay
from scripts import bootstrap

ROOT = Path(__file__).resolve().parents[2]


class Contracts(unittest.TestCase):
    def test_bootstrap_preserves_secrets(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bootstrap,"ROOT",Path(tmp)):
            (Path(tmp)/".env.example").write_bytes((ROOT/".env.example").read_bytes())
            bootstrap.initialize()
            env = (Path(tmp)/".env").read_text()
            values = dict(line.split("=",1) for line in env.splitlines())
            self.assertEqual(values["POSTGRES_DB"], "supply_chain")
            self.assertTrue(all(values.values()))
            self.assertNotEqual(values["SC_GRAFANA_ADMIN_PASSWORD"], values["POSTGRES_PASSWORD"])
            with self.assertRaises(FileExistsError):
                bootstrap.initialize()
            self.assertEqual((Path(tmp)/".env").read_text(), env)

    def test_chronology(self):
        row = dict(order_id="o", customer_id="c", order_purchase_timestamp="2018-01-01",
                   order_approved_at="2018-01-01", order_delivered_carrier_date="",
                   order_delivered_customer_date=None, order_estimated_delivery_date="2018-01-03")
        events = replay.generate_events([row])
        self.assertEqual([e["event_type"] for e in replay.sort_events(events[::-1])],
                         ["ORDER_CREATED", "ORDER_APPROVED"])
        self.assertEqual(events[0]["event_id"], "o_ORDER_CREATED")
        self.assertNotIn("customer_id", events[1]["payload"])

    def test_atomic_replay(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(replay, "OUTPUT_DIR", Path(tmp)):
            event = {"event_id":"test", "value":1}
            path = replay.write_event(event, 1)
            self.assertEqual(path, replay.write_event(event, 1))
            with self.assertRaises(FileExistsError):
                replay.write_event(dict(event,value=2), 1)
            self.assertEqual(json.loads(path.read_text()), event)

    def test_feature_allowlist(self):
        config = json.loads((ROOT/"config/spark/ml_features.json").read_text())
        features = set(config["numeric_features"] + config["categorical_features"])
        self.assertFalse(features & {"delivery_days","is_late","order_delivered_customer_date",
                                     "order_status","order_id","review_score"})
        self.assertEqual(len(features), 10)

    def test_contract(self):
        mapping = json.loads((ROOT/"config/serving/gold_tables.json").read_text())
        self.assertEqual(len(set(mapping.values())), 13)
        for src, dst in mapping.items():
            self.assertEqual(src.split("/")[-1], dst.split(".")[-1])
        scoring = json.loads((ROOT/"config/business_rules/seller_scoring.json").read_text())
        self.assertAlmostEqual(sum(scoring["weights"].values()), 1.0)
