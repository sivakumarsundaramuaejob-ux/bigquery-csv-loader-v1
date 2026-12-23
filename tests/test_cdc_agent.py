import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import metadata_store
from cdc_agent import replicate_orders_file
from csv_validation import CsvValidationError
from orders_cdc import ORDERS_CDC_SCHEMA


VALID_CSV = (
    "order_id,customer_id,order_date,amount,status,time_created,time_updated\n"
    "1001,C001,2026-03-14,49.95,completed,"
    "2026-03-14T09:00:00Z,2026-03-14T09:00:00Z\n"
)


class CdcAgentTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.input_dir = self.root / "incoming"
        self.input_dir.mkdir()
        database_path = self.root / "pipeline.db"
        self.environment = patch.dict(
            "os.environ",
            {
                "PIPELINE_METADATA_URL": f"sqlite:///{database_path}",
                "ORDERS_CDC_INPUT_DIR": str(self.input_dir),
            },
        )
        self.environment.start()
        metadata_store._engine_for_url.cache_clear()

    def tearDown(self):
        metadata_store.get_engine().dispose()
        metadata_store._engine_for_url.cache_clear()
        self.environment.stop()
        self.temp_dir.cleanup()

    @patch("cdc_agent.bigquery.Client")
    def test_filename_and_fully_qualified_target_run_cdc_and_record_metadata(
        self, client_class
    ):
        csv_path = self.input_dir / "orders.csv"
        csv_path.write_text(VALID_CSV, encoding="utf-8")
        client = client_class.return_value
        client.get_table.return_value = SimpleNamespace(
            schema=list(ORDERS_CDC_SCHEMA), description="Orders"
        )
        client.load_table_from_file.return_value = MagicMock()

        archived_file = replicate_orders_file(
            "orders.csv", "sample-project.analytics.orders_cdc", location="US"
        )

        self.assertEqual(
            archived_file, self.input_dir.resolve() / "archive" / "orders.csv"
        )
        self.assertTrue(archived_file.is_file())
        client_class.assert_called_once_with(
            project="sample-project", location="US"
        )
        data = metadata_store.fetch_dashboard_data()
        self.assertEqual(data["runs"][0]["status"], "success")
        self.assertEqual(data["runs"][0]["files_processed"], 1)
        self.assertEqual(len(data["validations"]), 1)
        self.assertTrue(data["validations"][0]["passed"])
        self.assertEqual(len(data["lineage"]), 2)
        self.assertEqual(
            data["catalog"][0]["asset_id"],
            "bigquery://sample-project.analytics.orders_cdc",
        )

    @patch("cdc_agent.bigquery.Client")
    def test_validation_failure_is_logged_without_bigquery_access(self, client_class):
        csv_path = self.input_dir / "bad_orders.csv"
        csv_path.write_text(
            VALID_CSV.replace("1001,C001", "not-an-id,C001"),
            encoding="utf-8",
        )

        with self.assertRaises(CsvValidationError):
            replicate_orders_file(
                "bad_orders.csv", "sample-project.analytics.orders_cdc"
            )

        client_class.assert_not_called()
        data = metadata_store.fetch_dashboard_data()
        self.assertEqual(data["runs"][0]["status"], "failed")
        self.assertFalse(data["validations"][0]["passed"])
        self.assertIn(
            "order_id must be an integer", data["validations"][0]["issues"][0]
        )

    @patch("cdc_agent.bigquery.Client")
    def test_requires_fully_qualified_target_before_bigquery_access(self, client_class):
        csv_path = self.input_dir / "orders.csv"
        csv_path.write_text(VALID_CSV, encoding="utf-8")

        with self.assertRaisesRegex(ValueError, "project.dataset.table"):
            replicate_orders_file("orders.csv", "orders_cdc")

        client_class.assert_not_called()
        self.assertEqual(
            metadata_store.fetch_dashboard_data()["runs"][0]["status"], "failed"
        )


if __name__ == "__main__":
    unittest.main()
