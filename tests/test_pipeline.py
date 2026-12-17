"""Verification tests for fraud rules, 60s Spark windowing, and idempotent DB upsert."""
from datetime import datetime, timedelta, timezone
import os
import unittest


class TestFraudRules(unittest.TestCase):
    def test_reference_events(self):
        from src.fraud_rules import score_transaction

        high_amount_only = {
            "transaction_id": "ref-1",
            "customer_id": "c-1",
            "device_id": "device-001",
            "amount": 2500.0,
            "country": "FR",
            "usual_country": "FR",
            "merchant_id": "market-01",
        }
        res1 = score_transaction(high_amount_only)
        self.assertEqual(res1["risk_score"], 40)
        self.assertFalse(res1["is_suspicious"])
        self.assertEqual(res1["risk_reasons"], ["high_amount"])

        high_and_unusual = {
            "transaction_id": "ref-2",
            "customer_id": "c-2",
            "device_id": "device-002",
            "amount": 2500.0,
            "country": "US",
            "usual_country": "FR",
            "merchant_id": "market-01",
        }
        res2 = score_transaction(high_and_unusual)
        self.assertEqual(res2["risk_score"], 70)
        self.assertTrue(res2["is_suspicious"])
        self.assertEqual(res2["risk_reasons"], ["high_amount", "unusual_country"])

        no_signal = {
            "transaction_id": "ref-3",
            "customer_id": "c-3",
            "device_id": "device-003",
            "amount": 90.0,
            "country": "FR",
            "usual_country": "FR",
            "merchant_id": "market-01",
        }
        res3 = score_transaction(no_signal)
        self.assertEqual(res3["risk_score"], 0)
        self.assertFalse(res3["is_suspicious"])
        self.assertEqual(res3["risk_reasons"], [])

    def test_frequency_and_watchlist(self):
        from src.fraud_rules import score_transaction

        tx = {
            "transaction_id": "ref-4",
            "customer_id": "c-4",
            "device_id": "device-004",
            "amount": 100.0,
            "country": "FR",
            "usual_country": "FR",
            "merchant_id": "watchlist-merchant",
        }
        res = score_transaction(tx, customer_count_in_window=4)
        self.assertEqual(res["risk_score"], 50)
        self.assertTrue(res["is_suspicious"])
        self.assertEqual(res["risk_reasons"], ["high_frequency", "watchlist_merchant"])


class TestSparkAndDbIntegration(unittest.TestCase):
    @unittest.skipUnless(os.getenv("RUN_SPARK_TESTS") == "1", "Set RUN_SPARK_TESTS=1 inside Spark container")
    def test_spark_60s_event_time_window_and_reference_cases(self):
        from pyspark.sql import SparkSession
        from src.stream_processor import recent_events_schema, score_dataframe

        spark = SparkSession.builder.master("local[1]").appName("fraudpulse-test").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        try:
            t0 = datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone.utc)
            # 3 reference cases + 2 rapid transactions building on 2 prior ones from recent_events
            batch_rows = [
                ("ref-1", "c-ref-1", "device-001", t0, 2500.0, "EUR", "web", "market-01", "FR", "FR"),
                ("ref-2", "c-ref-2", "device-002", t0, 2500.0, "EUR", "mobile", "market-01", "US", "FR"),
                ("ref-3", "c-ref-3", "device-003", t0, 90.0, "EUR", "store", "market-01", "FR", "FR"),
                ("freq-3", "c-freq", "device-010", t0 + timedelta(seconds=30), 50.0, "EUR", "web", "market-01", "FR", "FR"),
                ("freq-4", "c-freq", "device-010", t0 + timedelta(seconds=45), 50.0, "EUR", "web", "market-01", "FR", "FR"),
                ("freq-late-window", "c-freq", "device-010", t0 + timedelta(seconds=150), 50.0, "EUR", "web", "market-01", "FR", "FR"),
            ]
            batch_df = spark.createDataFrame(
                batch_rows,
                schema=(
                    "transaction_id string, customer_id string, device_id string, "
                    "event_time timestamp, amount double, currency string, channel string, "
                    "merchant_id string, country string, usual_country string"
                ),
            )
            recent_df = spark.createDataFrame(
                [
                    ("freq-1", "c-freq", t0),
                    ("freq-2", "c-freq", t0 + timedelta(seconds=15)),
                ],
                schema=recent_events_schema,
            )
            results = {r.transaction_id: r for r in score_dataframe(batch_df, recent_df).collect()}

            self.assertEqual(results["ref-1"].risk_score, 40)
            self.assertFalse(results["ref-1"].is_suspicious)
            self.assertEqual(list(results["ref-1"].risk_reasons), ["high_amount"])

            self.assertEqual(results["ref-2"].risk_score, 70)
            self.assertTrue(results["ref-2"].is_suspicious)
            self.assertEqual(list(results["ref-2"].risk_reasons), ["high_amount", "unusual_country"])

            self.assertEqual(results["ref-3"].risk_score, 0)
            self.assertFalse(results["ref-3"].is_suspicious)
            self.assertEqual(list(results["ref-3"].risk_reasons), [])

            # freq-4 is the 4th tx within 45s -> high_frequency (+20)
            self.assertEqual(results["freq-4"].risk_score, 20)
            self.assertEqual(list(results["freq-4"].risk_reasons), ["high_frequency"])

            # freq-late-window is >60s after all prior events -> count is 1 -> score 0
            self.assertEqual(results["freq-late-window"].risk_score, 0)
            self.assertEqual(list(results["freq-late-window"].risk_reasons), [])
        finally:
            spark.stop()

    @unittest.skipUnless(os.getenv("RUN_DB_TESTS") == "1", "Set RUN_DB_TESTS=1 when PostgreSQL is reachable")
    def test_idempotent_upsert(self):
        from src import db

        conn = db.get_connection()
        try:
            db.ensure_schema(conn)
            tx_id = "test-idempotent-upsert-001"
            ts = datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone.utc)
            row1 = (tx_id, "c-test", "device-099", ts, 2500.0, "EUR", "web", "market-01", "FR", "FR", 40, False, ["high_amount"])
            row2 = (tx_id, "c-test", "device-099", ts, 2600.0, "EUR", "web", "market-01", "US", "FR", 70, True, ["high_amount", "unusual_country"])

            db.upsert_transactions(conn, [row1])
            db.upsert_transactions(conn, [row2])

            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*), MAX(amount), MAX(risk_score), BOOL_OR(is_suspicious), MAX(risk_reasons) FROM transactions WHERE transaction_id = %s;",
                    (tx_id,),
                )
                count, amount, risk_score, is_suspicious, reasons = cur.fetchone()
                self.assertEqual(count, 1)
                self.assertEqual(amount, 2600.0)
                self.assertEqual(risk_score, 70)
                self.assertTrue(is_suspicious)
                self.assertEqual(reasons, ["high_amount", "unusual_country"])
                cur.execute("DELETE FROM transactions WHERE transaction_id = %s;", (tx_id,))
            conn.commit()
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
