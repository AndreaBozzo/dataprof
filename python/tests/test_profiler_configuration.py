"""Profiler configuration, stop conditions, progress, and metric packs."""

from __future__ import annotations

import os

import pytest
from conftest import CSV_FILE, CSV_LARGE_FILE, SEMICOLON_FILE

try:
    import dataprof
except ImportError:
    pytest.skip(
        "dataprof native extension not built. Run: maturin develop --features python",
        allow_module_level=True,
    )


class TestProfilerConfig:
    def test_basic_config(self):
        cfg = dataprof._dataprof.ProfilerConfig()
        assert cfg.max_rows is None

    def test_semantic_hint_config(self):
        cfg = dataprof._dataprof.ProfilerConfig(
            positive_columns=["pressure"],
            identifier_columns=["order_id", "customer_id"],
            temporal_columns=["observed_on"],
        )
        assert cfg.positive_columns == ["pressure"]
        assert cfg.identifier_columns == ["order_id", "customer_id"]
        assert cfg.temporal_columns == ["observed_on"]

    def test_the_removed_positional_slots_refuse_any_value(self):
        # `engine` and `chunk_size` were the first two positional slots; they
        # stay in place so no later slot moves, and any value there raises.
        with pytest.raises(ValueError, match=r"^engine= was removed in 0\.16"):
            dataprof._dataprof.ProfilerConfig(None)
        with pytest.raises(ValueError, match=r"^chunk_size= was removed in 0\.16"):
            dataprof._dataprof.ProfilerConfig(chunk_size=None)

    def test_keyword_options_after_the_removed_ones(self):
        cfg = dataprof._dataprof.ProfilerConfig(
            locale="it-IT",
            positive_columns=["pressure"],
            identifier_columns=["order_id"],
            temporal_columns=["observed_on"],
            columns=["amount"],
        )

        assert cfg.locale == "IT"
        assert cfg.positive_columns == ["pressure"]
        assert cfg.identifier_columns == ["order_id"]
        assert cfg.temporal_columns == ["observed_on"]
        assert cfg.columns == ["amount"]

    def test_max_rows(self):
        if not os.path.exists(CSV_LARGE_FILE):
            pytest.skip("fixture missing")
        r = dataprof.profile(CSV_LARGE_FILE, max_rows=100)
        assert r.rows == 100
        assert not r.source_exhausted

    def test_csv_delimiter(self):
        if not os.path.exists(SEMICOLON_FILE):
            pytest.skip("fixture missing")
        r = dataprof.profile(SEMICOLON_FILE, csv_delimiter=";")
        assert r.rows > 0
        assert r.columns > 1

    def test_format_override(self):
        r = dataprof.profile(CSV_FILE, format="csv")
        assert r.rows > 0

    def test_max_rows_and_stop_condition_conflict(self):
        with pytest.raises(ValueError, match="Cannot specify both"):
            dataprof._dataprof.ProfilerConfig(
                max_rows=100,
                stop_condition=dataprof.StopCondition.max_rows(200),
            )


class TestStopCondition:
    def test_max_rows(self):
        sc = dataprof.StopCondition.max_rows(100)
        assert sc is not None

    def test_max_bytes(self):
        sc = dataprof.StopCondition.max_bytes(1000)
        assert sc is not None

    def test_never(self):
        sc = dataprof.StopCondition.never()
        assert sc is not None

    def test_or_composition(self):
        sc = dataprof.StopCondition.max_rows(100) | dataprof.StopCondition.max_bytes(1000)
        assert sc is not None

    def test_and_composition(self):
        sc = dataprof.StopCondition.max_rows(100) & dataprof.StopCondition.max_bytes(1000)
        assert sc is not None

    def test_profile_with_stop_condition(self):
        if not os.path.exists(CSV_LARGE_FILE):
            pytest.skip("fixture missing")
        r = dataprof.profile(
            CSV_LARGE_FILE,
            stop_condition=dataprof.StopCondition.max_rows(100),
        )
        assert r.rows == 100
        assert not r.source_exhausted


class TestConstructorArgumentErrors:
    """A bad stop count names the argument and the range."""

    @pytest.mark.parametrize(
        ("build", "argument"),
        [
            (dataprof.StopCondition.max_rows, "n"),
            (dataprof.StopCondition.max_bytes, "n"),
        ],
    )
    @pytest.mark.parametrize("value", [-1, 0, 2**64])
    def test_a_count_outside_the_range_names_the_argument(self, build, argument, value):
        with pytest.raises(ValueError) as caught:
            build(value)
        message = str(caught.value)
        assert message.startswith(f"{argument} must be an integer between 1 and ")
        assert message.endswith(f", got {value}.")

    @pytest.mark.parametrize(
        ("build", "argument"),
        [
            (dataprof.StopCondition.max_rows, "n"),
            (dataprof.StopCondition.max_bytes, "n"),
        ],
    )
    def test_a_non_integer_names_the_argument(self, build, argument):
        with pytest.raises(TypeError) as caught:
            build(1.5)
        message = str(caught.value)
        assert message.startswith(f"{argument} must be an integer between 1 and ")
        assert message.endswith(", got float.")
        with pytest.raises(TypeError, match=rf"^{argument} must be an integer between 1 and "):
            build("1")

    def test_one_is_still_a_valid_count(self):
        assert "MaxRows(1)" in repr(dataprof.StopCondition.max_rows(1))
        assert "MaxBytes(1)" in repr(dataprof.StopCondition.max_bytes(1))


class TestProgress:
    def test_progress_callback(self):
        events = []
        r = dataprof.profile(
            CSV_FILE,
            on_progress=lambda e: events.append(e.kind),
            progress_interval_ms=0,
        )
        assert r.rows > 0


class TestCsvConfigDelimiter:
    """Verify csv_delimiter reaches the CSV engine."""

    @pytest.fixture(autouse=True)
    def _check_fixture(self):
        if not os.path.exists(SEMICOLON_FILE):
            pytest.skip("semicolon fixture missing")

    def test_csv_delimiter(self):
        r = dataprof.profile(SEMICOLON_FILE, csv_delimiter=";")
        assert r.rows > 0
        assert r.columns > 1, "delimiter not applied — got single column"


class TestProfilerBuilder:
    def test_basic_csv(self):
        r = dataprof.Profiler().profile(CSV_FILE)
        assert r.rows > 0
        assert r.columns > 0

    def test_chaining(self):
        r = dataprof.Profiler().max_rows(10).profile(CSV_FILE)
        assert r.rows <= 10

    def test_with_dataframe(self):
        pd = pytest.importorskip("pandas")
        df = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        r = dataprof.Profiler().name("test_df").profile(df)
        assert r.rows == 3
        assert r.columns == 2

    def test_stop_when_object(self):
        r = dataprof.Profiler().stop_when(dataprof.StopCondition.max_rows(5)).profile(CSV_FILE)
        assert r.rows <= 5

    def test_stop_when_invalid_string(self):
        with pytest.raises(ValueError, match="Unknown stop_when shorthand"):
            dataprof.Profiler().stop_when("nonexistent")

    def test_metrics_all_packs(self):
        r = (
            dataprof.Profiler()
            .metrics(["schema", "statistics", "patterns", "quality"])
            .profile(CSV_FILE)
        )
        assert r.quality_score is not None

    def test_metrics_skip_quality(self):
        r = dataprof.Profiler().metrics(["schema", "statistics", "patterns"]).profile(CSV_FILE)
        assert r.quality_score is None

    def test_metrics_schema_only(self):
        r = dataprof.Profiler().metrics(["schema"]).profile(CSV_FILE)
        assert r.quality_score is None

    def test_metrics_invalid_pack(self):
        with pytest.raises(ValueError, match="Unknown metric packs"):
            dataprof.Profiler().metrics(["schema", "bogus"])

    def test_returns_self(self):
        p = dataprof.Profiler()
        assert p.max_rows(10) is p
        assert p.csv_delimiter(",") is p
        assert p.quality_dimensions(["completeness"]) is p
        assert p.columns(["id"]) is p
        assert p.positive_columns(["pressure"]) is p
        assert p.identifier_columns(["order_id"]) is p
        assert p.temporal_columns(["observed_on"]) is p
        assert p.temporal_pairs([("valid_from", "valid_until")]) is p

    def test_csv_delimiter(self):
        if not os.path.exists(SEMICOLON_FILE):
            pytest.skip("fixture missing")
        r = dataprof.Profiler().csv_delimiter(";").profile(SEMICOLON_FILE)
        assert r.columns > 1

    def test_repr(self):
        p = dataprof.Profiler().max_rows(100)
        r = repr(p)
        assert "Profiler(" in r
        assert "max_rows=100" in r


class TestMetricPacks:
    """Test metric pack selection via profile() function and Profiler builder."""

    def test_schema_only(self):
        r = dataprof.profile(CSV_FILE, metrics=["schema"])
        assert r.quality_score is None

    def test_schema_and_statistics(self):
        r = dataprof.profile(CSV_FILE, metrics=["schema", "statistics"])
        assert r.quality_score is None

    def test_all_packs(self):
        r = dataprof.profile(CSV_FILE, metrics=["schema", "statistics", "patterns", "quality"])
        assert r.quality_score is not None

    def test_none_means_all(self):
        r = dataprof.profile(CSV_FILE)
        assert r.quality_score is not None

    def test_builder_metrics(self):
        r = dataprof.Profiler().metrics(["schema", "quality"]).profile(CSV_FILE)
        assert r.quality_score is not None

    def test_metrics_with_dataframe(self):
        pd = pytest.importorskip("pandas")
        df = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        r = dataprof.profile(df, metrics=["schema"])
        assert r.quality_score is None

    def test_metrics_with_arrow(self):
        pa = pytest.importorskip("pyarrow")
        table = pa.table({"a": [1, 2, 3]})
        r = dataprof.profile(table, metrics=["schema", "statistics"])
        assert r.quality_score is None


def test_profiler_has_a_method_for_every_profile_option():
    """The builder covers profile()'s options, as the Python guide states."""
    import inspect

    options = {
        name
        for name, param in inspect.signature(dataprof.profile).parameters.items()
        if param.kind is inspect.Parameter.KEYWORD_ONLY
    }
    # jsonl_on_error is documented as profile()-only; removed options raise on
    # Profiler too.
    removed = {"engine", "chunk_size", "sampling"}
    missing = sorted(
        name
        for name in options - {"jsonl_on_error"} - removed
        if not callable(getattr(dataprof.Profiler, name, None))
    )
    assert missing == []


def test_profiler_encoding_reads_a_windows_1252_csv(tmp_path):
    path = tmp_path / "cafe.csv"
    path.write_bytes("name\ncaf\u00e9\n".encode("windows-1252"))
    report = dataprof.Profiler().encoding("windows-1252").profile(path)
    assert report.rows == 1
    assert report["name"].data_type == "string"
    assert (
        dataprof.profile(path, encoding="windows-1252").to_dict()["columns"]
        == report.to_dict()["columns"]
    )


@pytest.mark.parametrize("option", ["threads", "csv_skip_lines"])
@pytest.mark.parametrize("value", [True, False])
def test_a_bool_is_no_number_of_threads_or_lines(option, value, tmp_path):
    path = tmp_path / "data.csv"
    path.write_text("a\n1\n2\n", encoding="utf-8")
    for call in (
        lambda: dataprof.profile(path, **{option: value}),
        lambda: dataprof.profile_file(path, **{option: value}),
        lambda: getattr(dataprof.Profiler(), option)(value).profile(path),
    ):
        with pytest.raises(TypeError, match=rf"^{option} must be an integer .*, got bool\.$"):
            call()
