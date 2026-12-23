import csv
from pathlib import Path
from typing import Callable, Optional, Sequence


MAX_REPORTED_ISSUES = 100


class CsvValidationError(ValueError):
    def __init__(self, issues: list[str]):
        self.issues = tuple(issues)
        super().__init__("; ".join(self.issues))


def _validate_headers(headers: list[str]) -> list[str]:
    issues = []
    seen_headers: dict[str, int] = {}

    if not headers:
        return ["header row is empty"]

    for column_number, header in enumerate(headers, start=1):
        normalized_header = header.strip().casefold()
        if not normalized_header:
            issues.append(f"header column {column_number} is blank")
            continue
        if header != header.strip():
            issues.append(
                f"header column {column_number} has leading or trailing whitespace"
            )
        if normalized_header in seen_headers:
            issues.append(
                f"header {header.strip()!r} duplicates column "
                f"{seen_headers[normalized_header]}"
            )
        else:
            seen_headers[normalized_header] = column_number

    return issues


def validate_csv_file(
    file_path: Path,
    expected_headers: Optional[Sequence[str]] = None,
    row_validator: Optional[Callable[[dict[str, str], int], list[str]]] = None,
) -> None:
    try:
        with file_path.open("r", encoding="utf-8-sig", newline="") as csv_file:
            reader = csv.reader(csv_file, strict=True)
            try:
                headers = next(reader)
            except StopIteration as exc:
                raise CsvValidationError(
                    ["file is empty; a header row is required"]
                ) from exc

            issues = _validate_headers(headers)
            valid_row_count = 0
            omitted_issues = False
            expected_header_list = (
                list(expected_headers) if expected_headers is not None else None
            )
            headers_match = (
                expected_header_list is None or headers == expected_header_list
            )

            if expected_header_list is not None and not headers_match:
                issues.append(
                    "header must exactly match: " + ", ".join(expected_header_list)
                )

            def report_issue(issue: str) -> None:
                nonlocal omitted_issues
                if len(issues) < MAX_REPORTED_ISSUES:
                    issues.append(issue)
                else:
                    omitted_issues = True

            for row in reader:
                line_number = reader.line_num
                if not row or all(not value.strip() for value in row):
                    report_issue(f"line {line_number} is blank")
                    continue
                if len(row) != len(headers):
                    report_issue(
                        f"line {line_number} has {len(row)} columns; "
                        f"expected {len(headers)}"
                    )
                    continue
                valid_row_count += 1
                if row_validator is not None and headers_match:
                    values = dict(zip(headers, row))
                    for issue in row_validator(values, line_number):
                        report_issue(f"line {line_number}: {issue}")

            if valid_row_count == 0:
                report_issue("no nonblank data rows with the expected columns")
            if omitted_issues:
                issues.append(
                    f"additional validation issues omitted after "
                    f"{MAX_REPORTED_ISSUES}"
                )
    except csv.Error as exc:
        raise CsvValidationError(
            [f"malformed CSV near line {reader.line_num}: {exc}"]
        ) from exc
    except UnicodeDecodeError as exc:
        raise CsvValidationError(["file must be UTF-8 encoded"]) from exc

    if issues:
        raise CsvValidationError(issues)
