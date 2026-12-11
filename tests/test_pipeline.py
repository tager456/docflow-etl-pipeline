import json
import unittest

from docflow.pipeline import DatasetETLPipeline, ValidationRule
from docflow.server import dispatch_request


class TestDatasetETLPipeline(unittest.TestCase):
    def test_ingest_validates_deduplicates_and_redacts_pii(self) -> None:
        pipeline = DatasetETLPipeline(db_path=":memory:", rule=ValidationRule(min_chars=10))
        batch = [
            {"id": "1", "text": "Contact dev@example.org or +995 555 12 34 56 for webhook specs.", "split": "train"},
            {"id": "2", "text": "Contact dev@example.org or +995 555 12 34 56 for webhook specs.", "split": "train"},
            {"id": "3", "text": "short", "split": "train"},
            {"id": "4", "text": "Valid evaluation sample for regression suite.", "split": "invalid_split"},
            {"id": "5", "text": "Valid evaluation sample for regression suite.", "split": "val"},
        ]
        report = pipeline.ingest_batch("sprint-01", batch)
        self.assertEqual(report.total_input, 5)
        self.assertEqual(report.accepted, 2)
        self.assertEqual(report.duplicates_dropped, 1)
        self.assertEqual(report.rejected, 2)
        self.assertIn("[EMAIL]", report.records[0].text)
        self.assertIn("[PHONE]", report.records[0].text)

    def test_cross_batch_deduplication_and_telemetry(self) -> None:
        pipeline = DatasetETLPipeline(db_path=":memory:")
        pipeline.ingest_batch("b1", [{"text": "Structured JSON payload validation pipeline example."}])
        r2 = pipeline.ingest_batch("b2", [{"text": "Structured JSON payload validation pipeline example."}])
        self.assertEqual(r2.accepted, 0)
        self.assertEqual(r2.duplicates_dropped, 1)
        self.assertEqual(len(pipeline.list_batches()), 2)

    def test_http_rest_endpoints(self) -> None:
        pipeline = DatasetETLPipeline(db_path=":memory:")
        code, health = dispatch_request(pipeline, "GET", "/health")
        self.assertEqual(code, 200)
        self.assertEqual(health["status"], "ok")

        body = json.dumps({
            "batch_id": "api-batch-1",
            "records": [{"id": "a1", "text": "Automated ETL preprocessing sample record.", "split": "test"}],
        }).encode("utf-8")
        code, ingest = dispatch_request(pipeline, "POST", "/v1/ingest", body)
        self.assertEqual(code, 200)
        self.assertEqual(ingest["accepted"], 1)

        bad_code, _ = dispatch_request(pipeline, "POST", "/v1/ingest", b"{bad")
        self.assertEqual(bad_code, 400)


if __name__ == "__main__":
    unittest.main()
