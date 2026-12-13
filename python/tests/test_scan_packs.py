"""Row quality and counters past the reservoir with only quality selected (#1563)."""

from pathlib import Path

import dataprof as dp
import pytest


@pytest.mark.parametrize("metrics", [["schema", "quality"], None])
def test_row_quality_with_short_and_long_records(tmp_path: Path, metrics: list[str] | None) -> None:
    path = tmp_path / "ragged.csv"
    path.write_text("id,a,b\n1,abc,x\n1,abc\n1,abc,\n1,abc,x\n2,,y,extra\n")
    columns = {"id": [1, 1, 1, 1, 2], "a": ["abc"] * 4 + [None], "b": ["x", None, None, "x", "y"]}
    for report in (
        dp.profile(columns, metrics=metrics),
        dp.profile(path, engine="incremental", metrics=metrics),
        dp.profile(path, engine="columnar", metrics=metrics),
    ):
        quality = report.to_dict()["quality"]
        assert quality["uniqueness"]["duplicate_rows"] == 2
        assert quality["uniqueness"]["duplicate_rows_approximate"] is False
        (rows,) = [
            c
            for c in quality["completeness"]["contributions"]
            if c["component"] == "incomplete_rows"
        ]
        assert rows["checked"] == 5
        assert rows["checked"] - rows["failing"] == 2
        assert report.check(max_duplicate_rows=1).checks[0].status == "failed"
        assert report.check(max_duplicate_rows=2).checks[0].status == "passed"


def test_quality_without_patterns_counts_every_value(tmp_path: Path) -> None:
    path = tmp_path / "scales.csv"
    path.write_text("value,note\n" + "1.23,ok\n" * 12000 + "1.2345,CafÃ©\n", encoding="utf-8")
    for engine in ("incremental", "columnar"):
        report = dp.profile(path, engine=engine, metrics=["schema", "quality"])
        quality = report.to_dict()["quality"]
        for dimension, component in (
            ("precision", "decimal_scale"),
            ("consistency", "encoding_artifacts"),
        ):
            (entry,) = [
                c
                for c in quality[dimension]["contributions"]
                if c["component"] == component
                and c["column"] == ("value" if dimension == "precision" else "note")
            ]
            assert (entry["checked"], entry["failing"]) == (12001, 1)
