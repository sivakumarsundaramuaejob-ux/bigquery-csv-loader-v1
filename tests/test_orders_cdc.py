import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

from csv_validation import CsvValidationError
from orders_cdc import (
    ORDERS_CDC_SCHEMA,
    process_validated_orders_cdc_file,
    validate_orders_cdc_file,
)


VALID_CSV = (
    "order_id,customer_id,order_date,amount,status,time_created,time_updated\n"
    "1001,C001,2026-03-14,49.95,completed,"
    "2026-03-14T09:00:00Z,2026-03-14T09:00:00Z\n"
)


class OrdersCdcTests(unittest.TestCase):
    def test_validates_cdc_fields_and_timestamps(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            csv_path = Path(temp_dir) / "orders.csv"
            csv_path.write_text(VALID_CSV, encoding="utf-8")

            validate_orders_cdc_file(csv_path)

    def test_rejects_invalid_order_and_non_monotonic_timestamps(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            csv_path = Path(temp_dir) / "orders.csv"
            csv_path.write_text(
                "order_id,customer_id,order_date,amount,status,time_created,time_updated\n"
                "not-an-id,C001,2026-03-14,49.95,completed,"
                "2026-03-14T09:00:00Z,2026-03-13T09:00:00Z\n",
                encoding="utf-8",
            )

            with self.assertRaises(CsvValidationError) as error:
                validate_orders_cdc_file(csv_path)

        self.assertIn("order_id must be an integer", str(error.exception))
        self.assertIn(
            "time_updated cannot be earlier than time_created",
            str(error.exception),
        )

    def test_rejects_headers_that_do_not_match_orders_schema(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            csv_path = Path(temp_dir) / "orders.csv"
            csv_path.write_text(
                VALID_CSV.replace("order_id,", "id,", 1),
                encoding="utf-8",
            )

            with self.assertRaisesRegex(
                CsvValidationError, "header must exactly match"
            ):
                validate_orders_cdc_file(csv_path)

    def test_loads_merges_and_archives_validated_file(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            input_dir = Path(temp_dir) / "incoming"
            input_dir.mkdir()
            csv_path = input_dir / "orders.csv"
            csv_path.write_text(VALID_CSV, encoding="utf-8")
            archive_dir = input_dir / "archive"

            client = MagicMock()
            load_job = MagicMock()
            client.load_table_from_file.return_value = load_job
            client.get_table.return_value.schema = list(ORDERS_CDC_SCHEMA)

            archived = process_validated_orders_cdc_file(
                file_path=csv_path,
                archive_dir=archive_dir,
                client=client,
                project="sample-project",
                dataset="analytics",
                table="orders_cdc",
                location="US",
            )

            self.assertEqual(archived, archive_dir / "orders.csv")
            self.assertTrue(archived.is_file())
            self.assertFalse(csv_path.exists())
            load_job.result.assert_called_once_with()
            self.assertEqual(
                client.load_table_from_file.call_args.args[1],
                "sample-project.analytics._orders_cdc_stage",
            )
            job_config = client.load_table_from_file.call_args.kwargs["job_config"]
            self.assertEqual(job_config.skip_leading_rows, 1)
            self.assertEqual(job_config.write_disposition, "WRITE_TRUNCATE")
            self.assertEqual(client.query.call_count, 2)
            merge_sql = client.query.call_args_list[1].args[0]
            self.assertIn("ROW_NUMBER()", merge_sql)
            self.assertIn("S.time_updated > T.time_updated", merge_sql)
            client.delete_table.assert_called_once_with(
                "sample-project.analytics._orders_cdc_stage",
                not_found_ok=True,
            )

    def test_existing_archive_file_prevents_cloud_operations(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            input_dir = Path(temp_dir) / "incoming"
            archive_dir = input_dir / "archive"
            archive_dir.mkdir(parents=True)
            csv_path = input_dir / "orders.csv"
            csv_path.write_text(VALID_CSV, encoding="utf-8")
            (archive_dir / csv_path.name).write_text("already processed")
            client = MagicMock()

            with self.assertRaises(FileExistsError):
                process_validated_orders_cdc_file(
                    file_path=csv_path,
                    archive_dir=archive_dir,
                    client=client,
                    project="sample-project",
                    dataset="analytics",
                    table="orders_cdc",
                )

        client.query.assert_not_called()
        client.load_table_from_file.assert_not_called()

    def test_incompatible_target_schema_stops_before_file_load(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            input_dir = Path(temp_dir) / "incoming"
            input_dir.mkdir()
            csv_path = input_dir / "orders.csv"
            csv_path.write_text(VALID_CSV, encoding="utf-8")
            client = MagicMock()
            client.get_table.return_value.schema = [
                SimpleNamespace(name="order_id", field_type="STRING", mode="NULLABLE")
            ]

            with self.assertRaisesRegex(ValueError, "incompatible CDC columns"):
                process_validated_orders_cdc_file(
                    file_path=csv_path,
                    archive_dir=input_dir / "archive",
                    client=client,
                    project="sample-project",
                    dataset="analytics",
                    table="orders_cdc",
                )

            self.assertTrue(csv_path.exists())

        client.load_table_from_file.assert_not_called()


if __name__ == "__main__":
    unittest.main()
