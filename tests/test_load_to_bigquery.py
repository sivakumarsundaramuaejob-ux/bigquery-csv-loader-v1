import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from csv_validation import CsvValidationError
from load_to_bigquery import load_csv_to_bigquery


class LoadCsvToBigQueryTests(unittest.TestCase):
    @patch("load_to_bigquery.bigquery.Client")
    def test_loads_csv_with_autodetect_and_append(self, client_class):
        client = client_class.return_value
        job = MagicMock()
        client.load_table_from_file.return_value = job

        with tempfile.TemporaryDirectory() as temp_dir:
            csv_path = Path(temp_dir) / "data.csv"
            csv_path.write_text("name\nAda\n", encoding="utf-8")

            result = load_csv_to_bigquery(
                csv_path, "sample-project", "analytics", "people", "US"
            )

        self.assertIs(result, job)
        client_class.assert_called_once_with(project="sample-project", location="US")
        args, kwargs = client.load_table_from_file.call_args
        self.assertEqual(args[1], "sample-project.analytics.people")
        self.assertEqual(kwargs["job_config"].autodetect, True)
        self.assertEqual(
            kwargs["job_config"].write_disposition,
            "WRITE_APPEND",
        )
        job.result.assert_called_once_with()

    @patch("load_to_bigquery.bigquery.Client")
    def test_missing_file_fails_before_creating_client(self, client_class):
        with self.assertRaises(FileNotFoundError):
            load_csv_to_bigquery(
                Path("/missing/data.csv"), "sample-project", "analytics", "people"
            )

        client_class.assert_not_called()

    @patch("load_to_bigquery.bigquery.Client")
    def test_inconsistent_rows_fail_before_creating_client(self, client_class):
        with tempfile.TemporaryDirectory() as temp_dir:
            csv_path = Path(temp_dir) / "data.csv"
            csv_path.write_text("id,name\n1,Ada\n2\n", encoding="utf-8")

            with self.assertRaisesRegex(
                CsvValidationError, "line 3 has 1 columns; expected 2"
            ):
                load_csv_to_bigquery(
                    csv_path, "sample-project", "analytics", "people"
                )

        client_class.assert_not_called()

    @patch("load_to_bigquery.bigquery.Client")
    def test_duplicate_headers_fail_before_creating_client(self, client_class):
        with tempfile.TemporaryDirectory() as temp_dir:
            csv_path = Path(temp_dir) / "data.csv"
            csv_path.write_text("id,ID\n1,1\n", encoding="utf-8")

            with self.assertRaisesRegex(CsvValidationError, "duplicates column 1"):
                load_csv_to_bigquery(
                    csv_path, "sample-project", "analytics", "people"
                )

        client_class.assert_not_called()

    @patch("load_to_bigquery.bigquery.Client")
    def test_header_only_csv_fails_before_creating_client(self, client_class):
        with tempfile.TemporaryDirectory() as temp_dir:
            csv_path = Path(temp_dir) / "data.csv"
            csv_path.write_text("id,name\n", encoding="utf-8")

            with self.assertRaisesRegex(CsvValidationError, "no nonblank data rows"):
                load_csv_to_bigquery(
                    csv_path, "sample-project", "analytics", "people"
                )

        client_class.assert_not_called()

    @patch("load_to_bigquery.bigquery.Client")
    def test_blank_rows_fail_before_creating_client(self, client_class):
        with tempfile.TemporaryDirectory() as temp_dir:
            csv_path = Path(temp_dir) / "data.csv"
            csv_path.write_text("id,name\n1,Ada\n,\n2,Bob\n", encoding="utf-8")

            with self.assertRaisesRegex(CsvValidationError, "line 3 is blank"):
                load_csv_to_bigquery(
                    csv_path, "sample-project", "analytics", "people"
                )

        client_class.assert_not_called()


if __name__ == "__main__":
    unittest.main()
