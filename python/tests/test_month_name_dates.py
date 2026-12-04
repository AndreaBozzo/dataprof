"""Month-name dates on Python input routes. Rust twin: tests/it/month_name_dates.rs."""

import csv
import importlib.util
from collections.abc import Iterator
from datetime import date
from io import StringIO

import dataprof as dp

REFERENCE = "2024-12-31"
DATES = (
    (["15 Jan 2024", "16 JANUARY 2024"], "2024-01-16"),
    (["Sept 5, 2024", "September 6 2024"], "2024-09-06"),
    (["1-jUn-2024", "2-June-2024"], "2024-06-02"),
    (["15 gennaio 2024", "16 GEN. 2024"], "2024-01-16"),
    (["15. März 2024", "16 MÄRZ 2024"], "2024-03-16"),
    (["1. Okt. 2024", "2 okt 2024"], "2024-10-02"),
    (["28 février 2024", "29 FÉVR. 2024"], "2024-02-29"),
    (["5 AOÛT 2024", "6 août 2024"], "2024-08-06"),
    (["1 DÉCEMBRE 2024", "2 déc 2024"], "2024-12-02"),
    (["May 5, 2024", "6. Mai 2024"], "2024-05-06"),
)
TEXT = (
    ["15 Janx 2024", "16 Janx 2024"],
    ["Jan 2024", "September 2024"],
    ["2024-09", "2025-01"],
    ["Mon, 15 Jan 2024", "Tue, 16 Jan 2024"],
    ["15 Jan 2024 10:30", "Jan 16, 2024T10:30"],
    ["15 Jan 24", "Jan 16, 24"],
    ["May 5 people", "March 2024 report"],
    ["on 15 Jan 2024", "15 Jan 2024 shipped"],
)


def reports(cells: list[str]) -> Iterator[tuple[str, dp.ProfileReport]]:
    output = StringIO()
    csv.writer(output).writerows([["event"], *[[value] for value in cells]])
    data = output.getvalue().encode()
    yield "dict", dp.profile({"event": cells}, locale="it", reference_date=REFERENCE)
    yield (
        "records",
        dp.profile([{"event": value} for value in cells], locale="it", reference_date=REFERENCE),
    )
    if importlib.util.find_spec("pandas") is not None:
        import pandas as pd

        yield (
            "pandas object",
            dp.profile(
                pd.DataFrame({"event": pd.Series(cells, dtype=object)}),
                locale="it",
                reference_date=REFERENCE,
            ),
        )
    for engine in ("auto", "columnar"):
        yield (
            f"csv bytes {engine}",
            dp.profile(data, format="csv", engine=engine, locale="it", reference_date=REFERENCE),
        )


def test_month_name_dates_are_dates_on_every_python_route():
    wrong = []
    for cells, newest in DATES:
        fingerprint = None
        age = (date.fromisoformat(REFERENCE) - date.fromisoformat(newest)).days
        for route, report in reports(cells):
            payload = report.to_dict()
            column = payload["columns"][0]
            location = f"{cells} [{route}]"
            if (column["data_type"], column.get("invalid_count")) != ("date", 0):
                wrong.append(f"{location}: {column}")
            check = report.check(max_date_age={"event": age}, max_date_gap={"event": 1})
            observed = [(c.status, c.observed) for c in check.checks]
            if observed != [("passed", age), ("passed", 1)]:
                wrong.append(f"{location}: {observed}")
            current = column.get("fingerprint")
            if not current or (fingerprint and current != fingerprint):
                wrong.append(f"{location}: fingerprint {current}, expected {fingerprint}")
            fingerprint = current
            quality = payload["quality"]
            consistency = quality["consistency"]
            timeliness = quality.get("timeliness") or {}
            if (consistency["data_type_consistency"], consistency["format_violations"]) != (100, 0):
                wrong.append(f"{location}: {consistency}")
            if (timeliness.get("date_values_checked"), timeliness.get("invalid_date_values")) != (
                2,
                0,
            ):
                wrong.append(f"{location}: {timeliness}")
    assert not wrong, "\n".join(wrong)


def test_month_name_look_alikes_stay_text_on_every_python_route():
    wrong = []
    for cells in TEXT:
        for route, report in reports(cells):
            column = report.to_dict()["columns"][0]
            if column["data_type"] != "string" or column["type_homogeneity"]["date"]:
                wrong.append(f"{cells} [{route}]: {column}")
    assert not wrong, "\n".join(wrong)


def test_invalid_and_mixed_month_name_dates_are_reported_on_every_python_route():
    wrong = []
    for cells, invalid, mixed in (
        (["28 Feb 2024", "29 févr. 2024", "31 Feb 2024", "30 Feb 2024"], 2, 0),
        (["2024-01-15", "2024-01-16", "2024-01-17", "18 Jan 2024"], 0, 1),
    ):
        for route, report in reports(cells):
            payload = report.to_dict()
            column = payload["columns"][0]
            consistency = payload["quality"]["consistency"]
            failures = {c["component"]: c["failing"] for c in consistency["contributions"]}
            if (column["data_type"], column.get("invalid_count")) != ("date", invalid) or (
                failures.get("invalid_dates", 0),
                failures.get("mixed_date_formats", 0),
            ) != (invalid, mixed):
                wrong.append(f"{cells} [{route}]: {column}, {failures}")
    assert not wrong, "\n".join(wrong)
