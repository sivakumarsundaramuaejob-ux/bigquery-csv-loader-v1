import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import metadata_store


class MetadataStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        database_path = Path(self.temp_dir.name) / "pipeline.db"
        self.environment = patch.dict(
            "os.environ",
            {"PIPELINE_METADATA_URL": f"sqlite:///{database_path}"},
        )
        self.environment.start()
        metadata_store._engine_for_url.cache_clear()

    def tearDown(self):
        metadata_store.get_engine().dispose()
        metadata_store._engine_for_url.cache_clear()
        self.environment.stop()
        self.temp_dir.cleanup()

    def test_records_runs_validation_lineage_and_catalog_edits(self):
        run_id = metadata_store.start_pipeline_run(
            "scheduled__2026-03-14T09:00:00+00:00"
        )
        metadata_store.set_source_file_count(run_id, 1)
        metadata_store.record_validation_result(
            run_id, "orders.csv", passed=False, issues=["line 2: invalid amount"]
        )
        metadata_store.record_lineage_edge(
            run_id,
            "file://orders.csv",
            "bigquery://sample.analytics._orders_cdc_stage",
            "Load validated CSV",
        )
        metadata_store.finish_pipeline_run(
            run_id, "failed", error_message="CSV validation failed"
        )

        schema = [
            SimpleNamespace(
                name="order_id",
                field_type="INT64",
                mode="REQUIRED",
                description=None,
            ),
            SimpleNamespace(
                name="status",
                field_type="STRING",
                mode="NULLABLE",
                description="Order state",
            ),
        ]
        asset_id = metadata_store.sync_catalog_asset(
            "sample",
            "analytics",
            "orders_cdc",
            "Orders from incremental CDC feeds",
            schema,
        )
        metadata_store.update_catalog_asset_description(asset_id, "Order facts")
        metadata_store.update_catalog_column(
            asset_id, "order_id", "Unique order key", ["primary-key", " pii "]
        )
        metadata_store.sync_catalog_asset(
            "sample",
            "analytics",
            "orders_cdc",
            "BigQuery-synced table description",
            [
                SimpleNamespace(
                    name="order_id",
                    field_type="INT64",
                    mode="REQUIRED",
                    description="BigQuery-synced field description",
                )
            ],
        )

        data = metadata_store.fetch_dashboard_data()
        self.assertEqual(data["runs"][0]["status"], "failed")
        self.assertEqual(data["runs"][0]["source_files_count"], 1)
        self.assertEqual(data["validations"][0]["issues"], ["line 2: invalid amount"])
        self.assertEqual(
            data["lineage"][0]["target_asset"],
            "bigquery://sample.analytics._orders_cdc_stage",
        )
        self.assertEqual(len(data["catalog"]), 1)
        self.assertEqual(data["catalog"][0]["description"], "Order facts")
        self.assertEqual(len(data["catalog"][0]["columns"]), 1)
        self.assertEqual(
            data["catalog"][0]["columns"][0]["description"], "Unique order key"
        )
        self.assertEqual(
            data["catalog"][0]["columns"][0]["tags"], ["primary-key", "pii"]
        )

    def test_rejects_unknown_run_status(self):
        with self.assertRaisesRegex(ValueError, "must be success or failed"):
            metadata_store.finish_pipeline_run("missing", "running")


if __name__ == "__main__":
    unittest.main()
