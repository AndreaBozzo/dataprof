"""``ProfileReport.check(policy=...)`` through the CLI's strict loader (#1623)."""

from __future__ import annotations

import codecs
import inspect
import json
import os
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from dataprof._report import _CHECK_POLICY_DEFAULTS
from dataprof.check import __main__ as entrypoint

FIXTURE = Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "quality_gate_parity.json"


def _fixture() -> dict[str, Any]:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def _generated_csv(rows: int) -> str:
    body = "".join(f"K-{n},{n % 7}\n" for n in range(rows))
    return f"key,bucket\n{body}"


def _cli_result(
    source: Path,
    policy_path: Path,
    capsys: pytest.CaptureFixture[str],
    *flags: str,
) -> tuple[int, dict[str, Any]]:
    code = entrypoint.main([str(source), "--policy", str(policy_path), "--json", *flags])
    out, _ = capsys.readouterr()
    return code, json.loads(out)


def _check_summary(document: dict[str, Any]) -> tuple[str, list[tuple[str, str]]]:
    checks = sorted((check["code"], check["status"]) for check in document["checks"])
    return document["verdict"], checks


def _detailed_check_summary(
    document: dict[str, Any],
) -> tuple[str, list[tuple[str, str, str, str, str]]]:
    checks = sorted(
        (
            check["code"],
            check.get("column") or "",
            check.get("dimension") or "",
            check.get("finding") or "",
            check["status"],
        )
        for check in document["checks"]
    )
    return document["verdict"], checks


@pytest.fixture(scope="module")
def sample_csv(tmp_path_factory: pytest.TempPathFactory) -> Path:
    directory = tmp_path_factory.mktemp("policy_file")
    path = directory / "orders.csv"
    path.write_text("id,amount\n1,10\n2,\n3,30\n", encoding="utf-8")
    return path


@pytest.fixture(scope="module")
def rich_datasets(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    directory = tmp_path_factory.mktemp("rich_policy")
    fixture = _fixture()

    orders = directory / "parity_orders.csv"
    orders.write_text(fixture["csv"], encoding="utf-8")

    generated = directory / "generated.csv"
    generated.write_text(_generated_csv(fixture["generated_rows"]), encoding="utf-8")

    # Source with numeric, invalid numeric, date, and string columns so every
    # policy key (including date age/gap/lag/regression and invalid counts) is
    # evaluated end-to-end.
    base_csv = directory / "rich_baseline.csv"
    base_csv.write_text(
        "id,amount,event_date,category\n"
        "1,10,2026-01-01,a\n"
        "2,20,2026-01-02,b\n"
        "3,30,2026-01-03,c\n"
        "4,40,2026-01-04,d\n",
        encoding="utf-8",
    )
    curr_csv = directory / "rich_current.csv"
    curr_csv.write_text(
        "id,amount,event_date,category\n"
        "1,10,2026-01-01,a\n"
        "2,20,2026-01-02,b\n"
        "3,oops,2026-01-05,c\n"
        "4,40,2026-01-06,d\n",
        encoding="utf-8",
    )
    baseline_json = directory / "rich_baseline.json"
    dp.profile_file(
        base_csv,
        reference_date="2026-01-05",
        temporal_columns=["event_date"],
    ).save(baseline_json)

    simple_base_csv = directory / "simple_yesterday.csv"
    simple_base_csv.write_text("id,amount\n1,10\n2,20\n3,30\n", encoding="utf-8")
    simple_base_json = directory / "simple_baseline.json"
    dp.profile_file(simple_base_csv).save(simple_base_json)

    return {
        "orders": orders,
        "generated": generated,
        "rich_current": curr_csv,
        "rich_baseline": baseline_json,
        "simple_baseline": simple_base_json,
    }


def test_parity_with_cli_across_all_policy_files_and_keys(
    sample_csv: Path,
    rich_datasets: dict[str, Path],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Every CLI test policy, #1608 fixture document, and loader key agrees with the CLI."""
    fixture = _fixture()

    # Each entry: (name, source, raw_bytes, cli_flags, profile_kwargs, baseline_path)
    cases: list[tuple[str, Path, bytes, list[str], dict[str, Any], Path | None]] = [
        # --- Policies from test_check_entrypoint.py ---
        (
            "entrypoint_full_absolute",
            sample_csv,
            json.dumps(
                {
                    "min_rows": 1,
                    "min_quality_score": 0,
                    "min_dimension_scores": {"completeness": 0},
                    "max_null_percentage": {"*": 100, "amount": 50},
                    "max_null_count": {"*": 0, "amount": 1},
                    "max_duplicate_rows": 0,
                    "unique_columns": ["id"],
                    "require_metrics": ["quality", "completeness"],
                    "forbid_findings": ["records_skipped"],
                    "scope": "observed",
                }
            ).encode("utf-8"),
            [],
            {},
            None,
        ),
        (
            "entrypoint_null_amount_zero",
            sample_csv,
            b'{"max_null_percentage": {"amount": 0}}',
            [],
            {},
            None,
        ),
        (
            "entrypoint_bom_min_quality",
            sample_csv,
            codecs.BOM_UTF8 + b'{"min_quality_score": 0}',
            [],
            {},
            None,
        ),
        (
            "entrypoint_first_run_allow_missing_baseline",
            sample_csv,
            json.dumps(
                {
                    "min_rows": 1,
                    "max_null_count_increase": {"*": 0, "amount": 0},
                    "allow_missing_baseline": True,
                }
            ).encode("utf-8"),
            ["--baseline", str(tmp_path / "absent-baseline.json")],
            {},
            None,
        ),
        (
            "entrypoint_checkpoint_rules_without_promote",
            sample_csv,
            json.dumps(
                {
                    "min_rows": 1,
                    "max_row_count_drop": 0,
                    "allow_missing_baseline": True,
                }
            ).encode("utf-8"),
            ["--baseline", str(tmp_path / "absent-baseline.json")],
            {},
            None,
        ),
        (
            "entrypoint_change_rules_with_baseline",
            sample_csv,
            json.dumps(
                {
                    "max_quality_score_drop": 100,
                    "max_dimension_score_drops": {"completeness": 100},
                    "max_null_percentage_increase": {"*": 100, "amount": 50},
                    "forbid_removed_columns": True,
                    "forbid_added_columns": True,
                }
            ).encode("utf-8"),
            ["--baseline", str(rich_datasets["simple_baseline"])],
            {},
            rich_datasets["simple_baseline"],
        ),
        (
            "entrypoint_require_columns",
            sample_csv,
            json.dumps({"require_columns": ["id", "note"]}).encode("utf-8"),
            [],
            {},
            None,
        ),
        (
            "entrypoint_exact_columns",
            sample_csv,
            json.dumps({"exact_columns": ["id", "amount"]}).encode("utf-8"),
            [],
            {},
            None,
        ),
        (
            "entrypoint_min_rows_one",
            sample_csv,
            b'{"min_rows": 1}',
            [],
            {},
            None,
        ),
        # --- Policy from tests/it/policy_document.rs ---
        (
            "rust_policy_document_null_count",
            sample_csv,
            b'{"max_null_count": {"id": 0, "*": 0}}',
            [],
            {},
            None,
        ),
        # --- Remaining loader keys: invalid %, dates, bounds, composite keys, all drift rules ---
        (
            "all_absolute_and_date_rules",
            rich_datasets["rich_current"],
            json.dumps(
                {
                    "min_rows": 4,
                    "min_quality_score": 50.5,
                    "min_dimension_scores": {"completeness": 80.5},
                    "max_null_percentage": 10.5,
                    "max_null_count": 0,
                    "max_invalid_percentage": {"amount": 30.0},
                    "max_invalid_count": {"amount": 1},
                    "max_duplicate_rows": 0,
                    "unique_columns": ["id", ["id", "category"]],
                    "max_date_age": {"event_date": 2},
                    "max_date_gap": {"event_date": 2},
                    "min_value": {"amount": 10, "id": 1},
                    "max_value": {"amount": 40.5, "id": 4},
                    "column_types": {"id": "integer", "event_date": "date"},
                    "allowed_values": {"category": ["A", "B"]},
                    "require_metrics": ["quality", "timeliness"],
                    "require_columns": ["id", "event_date"],
                    "forbid_findings": ["partial_scan"],
                    "scope": "full_source",
                }
            ).encode("utf-8"),
            ["--reference-date", "2026-01-07", "--temporal-column", "event_date"],
            {
                "reference_date": "2026-01-07",
                "temporal_columns": ["event_date"],
                "unique_keys": [["id", "category"]],
                "value_counts": ["category"],
            },
            None,
        ),
        (
            "all_baseline_rules_with_rolling_clock",
            rich_datasets["rich_current"],
            json.dumps(
                {
                    "timeliness_clock": "rolling",
                    "max_quality_score_drop": 50.5,
                    "max_dimension_score_drops": {"completeness": 25.0},
                    "max_null_percentage_increase": {"*": 10.0, "amount": 5.5},
                    "max_null_count_increase": {"*": 0, "amount": 0},
                    "max_distinct_drop": {"*": 50.0, "category": 10.0},
                    "max_mean_change": {"amount": 1000.0},
                    "max_row_count_drop": 10.5,
                    "max_row_count_growth": 25.0,
                    "forbid_value_changes": ["id", "category"],
                    "forbid_new_values": ["category"],
                    "forbid_date_format_changes": ["event_date"],
                    "forbid_date_regression": ["event_date"],
                    "max_date_lag_increase": {"event_date": 2},
                    "max_unchanged_days": 5,
                    "forbid_removed_columns": True,
                    "forbid_added_columns": True,
                }
            ).encode("utf-8"),
            [
                "--baseline",
                str(rich_datasets["rich_baseline"]),
                "--reference-date",
                "2026-01-07",
                "--temporal-column",
                "event_date",
            ],
            {
                "reference_date": "2026-01-07",
                "temporal_columns": ["event_date"],
                "value_counts": ["category"],
            },
            rich_datasets["rich_baseline"],
        ),
    ]

    cases.append(
        (
            "rules_per_group",
            rich_datasets["rich_current"],
            json.dumps(
                {"groups": {"min_rows": 2, "allowed_values": {"category": ["a", "b"]}}}
            ).encode("utf-8"),
            ["--group-by", "category", "--group-limit", "4"],
            {"group_by": "category", "group_limit": 4, "value_counts": ["category"]},
            None,
        )
    )

    # Add every #1608 fixture `documents` entry.
    for doc_case in fixture["documents"]:
        flags = (
            ["--baseline", str(tmp_path / "absent-baseline.json")]
            if "allow_missing_baseline" in doc_case["text"]
            else []
        )
        profile_kwargs: dict[str, Any] = {}
        if "unique_keys" in doc_case:
            profile_kwargs["unique_keys"] = doc_case["unique_keys"]
        cases.append(
            (
                f"fixture_doc_{doc_case['name']}",
                rich_datasets["orders"],
                doc_case["text"].encode("utf-8"),
                flags,
                profile_kwargs,
                None,
            )
        )

    # Add every #1608 fixture `cases` entry that the CLI supports (no column projection).
    for gate_case in fixture["cases"]:
        options = dict(gate_case["options"])
        if "columns" in options:
            continue
        source = rich_datasets[options.pop("input", "orders")]
        flags = [f"--metric={name}" for name in options.pop("metrics", [])]
        flags += [f"--{name.replace('_', '-')}={value}" for name, value in options.items()]
        prof_kwargs: dict[str, Any] = {}
        if "metrics" in gate_case["options"]:
            prof_kwargs["metrics"] = gate_case["options"]["metrics"]
        if "max_rows" in gate_case["options"]:
            prof_kwargs["stop_condition"] = dp.StopCondition.max_rows(
                gate_case["options"]["max_rows"]
            )
        if "duplicate_rows_exact_limit" in gate_case["options"]:
            prof_kwargs["duplicate_rows_exact_limit"] = gate_case["options"][
                "duplicate_rows_exact_limit"
            ]
        cases.append(
            (
                f"fixture_case_{gate_case['name']}",
                source,
                json.dumps(gate_case["policy"]).encode("utf-8"),
                flags,
                prof_kwargs,
                None,
            )
        )

    # Verify every check() policy key is covered by the parity suite.
    covered_keys: set[str] = set()
    for _, _, raw_bytes, _, _, _ in cases:
        covered_keys.update(json.loads(raw_bytes.decode("utf-8-sig")).keys())
    assert covered_keys == set(_CHECK_POLICY_DEFAULTS), (
        f"parity suite missed keys: {set(_CHECK_POLICY_DEFAULTS) - covered_keys}"
    )

    mismatches: list[str] = []
    for index, (name, source, raw_bytes, cli_flags, prof_kwargs, baseline_path) in enumerate(cases):
        policy_path = tmp_path / f"policy_{index}_{name}.json"
        policy_path.write_bytes(raw_bytes)

        code, cli_doc = _cli_result(source, policy_path, capsys, *cli_flags)
        if code == 3:
            mismatches.append(f"{name}: CLI returned error: {cli_doc}")
            continue

        report = dp.profile_file(source, **prof_kwargs)
        baseline = None if baseline_path is None else dp.ProfileReport.load(baseline_path)
        py_doc = report.check(policy=policy_path, baseline=baseline).to_dict()

        if _check_summary(py_doc) != _check_summary(cli_doc):
            mismatches.append(
                f"{name}: summary mismatch: check()={_check_summary(py_doc)} "
                f"vs cli={_check_summary(cli_doc)}"
            )
        elif _detailed_check_summary(py_doc) != _detailed_check_summary(cli_doc):
            mismatches.append(
                f"{name}: detailed check mismatch: check()={_detailed_check_summary(py_doc)} "
                f"vs cli={_detailed_check_summary(cli_doc)}"
            )

    assert not mismatches, "\n".join(mismatches)


@pytest.mark.parametrize("case", _fixture()["invalid_documents"], ids=lambda case: case["name"])
def test_invalid_policy_documents_raise_loader_error_naming_file(
    sample_csv: Path,
    tmp_path: Path,
    case: dict[str, Any],
) -> None:
    report = dp.profile_file(sample_csv)
    path = tmp_path / f"{case['name']}.json"
    path.write_text(case["text"], encoding="utf-8")

    with pytest.raises(ValueError) as caught:
        report.check(policy=path)

    message = str(caught.value)
    assert str(path) in message
    assert message.endswith(case["error"])


@pytest.mark.parametrize(
    ("raw_bytes", "expected_fragment"),
    [
        (b"{", "is not valid JSON:"),
        (b"[]", "must contain a JSON object of check() keywords and checkpoint options"),
        (b'{"typo": 90}', "has unknown policy keys: typo"),
        (b'{"min_quality_score": "90"}', "min_quality_score threshold must be a percentage"),
        (
            b'{"max_null_percentage": {"*": "20"}}',
            "max_null_percentage threshold must be a percentage between 0 and 100, got '20'",
        ),
        (b'{"min_rows": 1, "min_rows": 0}', "duplicate policy key: 'min_rows'"),
        (b'{"min_rows": 1.0}', "min_rows must be a whole number"),
        ('{"min_quality_score": 90}'.encode("utf-16"), "is not UTF-8:"),
        (b"[" * 100 + b"]" * 100, "is nested too deeply:"),
        (b'{"min_quality_score": 0e1000000000000000000}', "number out of range:"),
    ],
    ids=[
        "invalid_json",
        "non_object",
        "unknown_key",
        "quoted_threshold",
        "quoted_mapping_threshold",
        "duplicate_key",
        "float_for_int",
        "non_utf8",
        "too_deep",
        "huge_exponent",
    ],
)
def test_strict_loader_refusals(
    sample_csv: Path,
    tmp_path: Path,
    raw_bytes: bytes,
    expected_fragment: str,
) -> None:
    report = dp.profile_file(sample_csv)
    path = tmp_path / "bad_policy.json"
    path.write_bytes(raw_bytes)

    with pytest.raises(ValueError) as caught:
        report.check(policy=path)

    message = str(caught.value)
    assert str(path) in message
    assert expected_fragment in message


def test_bom_policy_file_is_accepted(sample_csv: Path, tmp_path: Path) -> None:
    report = dp.profile_file(sample_csv)
    path = tmp_path / "bom_policy.json"
    path.write_bytes(codecs.BOM_UTF8 + b'{"min_rows": 3, "max_null_count": {"id": 0}}')

    result = report.check(policy=path)
    assert result.verdict == "pass"
    assert result.to_dict() == report.check(min_rows=3, max_null_count={"id": 0}).to_dict()


def test_unreadable_policy_paths_raise_value_error(sample_csv: Path, tmp_path: Path) -> None:
    report = dp.profile_file(sample_csv)

    missing = tmp_path / "does_not_exist.json"
    with pytest.raises(ValueError, match=r"^cannot read policy file ") as caught:
        report.check(policy=missing)
    assert str(missing) in str(caught.value)

    directory = tmp_path / "a_dir"
    directory.mkdir()
    with pytest.raises(ValueError, match=r"^cannot read policy file ") as dir_caught:
        report.check(policy=directory)
    assert str(directory) in str(dir_caught.value)


def test_policy_accepts_str_path_pathlike_and_non_utf8_filename(
    sample_csv: Path, tmp_path: Path
) -> None:
    report = dp.profile_file(sample_csv)
    path = tmp_path / "policy.json"
    path.write_text('{"min_rows": 1}', encoding="utf-8")

    class CustomPath:
        def __fspath__(self) -> str:
            return str(path)

    expected = report.check(min_rows=1).to_dict()
    assert report.check(policy=str(path)).to_dict() == expected
    assert report.check(policy=path).to_dict() == expected
    assert report.check(policy=CustomPath()).to_dict() == expected

    with pytest.raises(TypeError, match="argument 'policy'"):
        report.check(policy=42)  # ty: ignore[invalid-argument-type]

    name = os.fsdecode(b"p-\xff") if os.name != "nt" else "p-\udcff"
    odd_path = tmp_path / f"{name}.json"
    try:
        odd_path.write_text('{"min_rows": 1}', encoding="utf-8")
    except OSError:
        pytest.skip("this file system takes only Unicode names")

    assert report.check(policy=odd_path).to_dict() == expected

    odd_path.write_text('{"min_rows": -1}', encoding="utf-8")
    with pytest.raises(ValueError, match="min_rows must be a whole number"):
        report.check(policy=odd_path)

    odd_path.write_text('{"typo": 1}', encoding="utf-8")
    with pytest.raises(ValueError, match="has unknown policy keys: typo"):
        report.check(policy=odd_path)


def test_a_flag_name_used_as_a_policy_key_is_answered_with_the_key(tmp_path: Path) -> None:
    """The parser stores a rule flag under its policy key, so it is the oracle."""
    flags = {
        option.removeprefix("--").replace("-", "_"): action.dest
        for action in entrypoint._parser([])._actions  # ty: ignore[missing-attribute]
        for option in action.option_strings
        if action.dest in entrypoint._POLICY_DEFAULTS  # ty: ignore[missing-attribute]
    }
    flags["unique_key"] = "unique_columns"
    renamed = {flag: key for flag, key in flags.items() if flag != key}
    assert {"min_quality", "max_row_drop", "column_type"} <= renamed.keys()

    path = tmp_path / "policy.json"
    for flag, key in renamed.items():
        path.write_text(json.dumps({flag: 1}), encoding="utf-8")
        with pytest.raises(ValueError) as refused:
            dp.profile({"a": [1]}).check(policy=path)
        assert f"unknown policy keys: {flag} (use {key}" in str(refused.value)


def test_promote_in_policy_file_is_refused_in_python_but_accepted_by_cli(
    sample_csv: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    report = dp.profile_file(sample_csv)
    promoted = tmp_path / "accepted.json"
    path = tmp_path / "promote_policy.json"
    path.write_text(json.dumps({"min_rows": 1, "promote": str(promoted)}), encoding="utf-8")

    with pytest.raises(ValueError) as caught:
        report.check(policy=path)

    message = str(caught.value)
    assert str(path) in message
    assert "promote" in message
    assert "report.save(path)" in message
    assert not promoted.exists()

    # Non-null invalid promote values are also refused with the promote error.
    for raw_value in ("", True):
        path.write_text(json.dumps({"min_rows": 1, "promote": raw_value}), encoding="utf-8")
        with pytest.raises(ValueError, match="promote"):
            report.check(policy=path)

    # Explicit JSON null means unset, matching the schema.
    path.write_text('{"min_rows": 1, "promote": null}', encoding="utf-8")
    assert report.check(policy=path).verdict == "pass"

    # The CLI still accepts promote in a policy file.
    path.write_text(json.dumps({"min_rows": 1, "promote": str(promoted)}), encoding="utf-8")
    code, cli_doc = _cli_result(sample_csv, path, capsys)
    assert code == 0
    assert cli_doc["verdict"] == "pass"
    assert promoted.is_file()


def test_keyword_overrides_policy_file_value_and_flips_verdict(
    sample_csv: Path, tmp_path: Path
) -> None:
    report = dp.profile_file(sample_csv)
    path = tmp_path / "policy.json"

    # File fails min_rows=100; overriding min_rows=1 passes.
    path.write_text('{"min_rows": 100}', encoding="utf-8")
    assert report.check(policy=path).verdict == "fail"
    assert report.check(policy=path, min_rows=1).verdict == "pass"

    # File passes max_null_percentage={"*": 100}; overriding replaces the whole map and fails.
    path.write_text('{"max_null_percentage": {"*": 100}}', encoding="utf-8")
    assert report.check(policy=path).verdict == "pass"
    tightened = report.check(policy=path, max_null_percentage={"amount": 0})
    assert tightened.verdict == "fail"
    assert tightened.to_dict() == report.check(max_null_percentage={"amount": 0}).to_dict()

    # Valid override replaces an invalid file value, matching the CLI.
    path.write_text('{"min_quality_score": 150}', encoding="utf-8")
    assert report.check(policy=path, min_quality_score=0).verdict == "pass"

    # Invalid override is not blamed on the policy file; an unoverridden invalid file key is.
    path.write_text('{"min_quality_score": 0}', encoding="utf-8")
    with pytest.raises(ValueError) as from_kwarg:
        report.check(policy=path, min_quality_score=150)
    assert str(path) not in str(from_kwarg.value)

    path.write_text('{"min_quality_score": 150}', encoding="utf-8")
    with pytest.raises(ValueError) as from_file:
        report.check(policy=path, max_duplicate_rows=0)
    assert str(path) in str(from_file.value)

    # Cross-key value_bounds error attributes to the file only when neither bound was overridden.
    path.write_text('{"min_value": {"amount": 20}, "max_value": {"amount": 10}}', encoding="utf-8")
    with pytest.raises(ValueError) as bounds_from_file:
        report.check(policy=path)
    assert str(path) in str(bounds_from_file.value)

    path.write_text('{"min_value": {"amount": 20}}', encoding="utf-8")
    with pytest.raises(ValueError) as bounds_from_kwarg:
        report.check(policy=path, max_value={"amount": 10})
    assert str(path) not in str(bounds_from_kwarg.value)


def test_keywords_combine_with_policy_file_and_defaults_do_not_override(
    sample_csv: Path, rich_datasets: dict[str, Path], tmp_path: Path
) -> None:
    report = dp.profile_file(sample_csv)
    capped = dp.profile_file(sample_csv, max_rows=2)
    baseline = dp.ProfileReport.load(rich_datasets["simple_baseline"])
    path = tmp_path / "policy.json"

    # Scope in file combines with a rule passed as a keyword, and default scope
    # does not overwrite the file's "observed".
    path.write_text('{"scope": "observed"}', encoding="utf-8")
    observed = capped.check(policy=path, min_quality_score=0)
    assert observed.scope == "observed"
    assert observed.verdict == "pass"

    # Unmentioned keyword combines with the file's rules.
    path.write_text('{"min_rows": 1}', encoding="utf-8")
    combined = report.check(policy=path, max_null_count={"amount": 0})
    assert combined.verdict == "fail"
    assert sorted((c.code, c.status) for c in combined.checks) == [
        ("max_null_count", "failed"),
        ("min_rows", "passed"),
    ]

    # Change rules in file combine with baseline=, or with allow_missing_baseline=True.
    path.write_text('{"min_rows": 1, "max_null_count_increase": {"amount": 0}}', encoding="utf-8")
    with pytest.raises(ValueError, match="pass baseline=ProfileReport.load") as no_base:
        report.check(policy=path)
    assert str(path) not in str(no_base.value)

    against_baseline = report.check(policy=path, baseline=baseline)
    assert against_baseline.verdict == "fail"

    first_run = report.check(policy=path, allow_missing_baseline=True)
    assert first_run.verdict == "pass"
    assert first_run.baseline_missing is True

    # allow_missing_baseline: true in the file is preserved when caller leaves default False.
    path.write_text(
        '{"min_rows": 1, "max_null_count_increase": {"amount": 0}, "allow_missing_baseline": true}',
        encoding="utf-8",
    )
    from_file_first_run = report.check(policy=path)
    assert from_file_first_run.verdict == "pass"
    assert from_file_first_run.baseline_missing is True

    # timeliness_clock: "rolling" in the file is preserved (would be inconclusive under "fixed").
    rolling_today = dp.profile_file(rich_datasets["rich_current"], temporal_columns=["event_date"])
    earlier_doc = json.loads(rolling_today.to_json())
    earlier_doc["quality"]["metrics"]["timeliness"]["clock"]["reference_date"] = "2026-01-01"
    rolling_yesterday = dp.ProfileReport.from_dict(earlier_doc)
    path.write_text(
        '{"max_quality_score_drop": 100, "timeliness_clock": "rolling"}',
        encoding="utf-8",
    )
    assert rolling_today.check(max_quality_score_drop=100, baseline=rolling_yesterday).verdict == (
        "inconclusive"
    )
    rolling_result = rolling_today.check(policy=path, baseline=rolling_yesterday)
    assert rolling_result.verdict == "pass"
    assert rolling_result.baseline is not None
    assert rolling_result.baseline["timeliness_clock"] == "rolling"


def test_check_signature_defaults_and_docstring_match_policy_table() -> None:
    sig = inspect.signature(dp.ProfileReport.check)

    # A keyword with a non-None default carries it in a sentinel, so check()
    # can tell an explicit default from an omitted keyword (#1635).
    def default(name: str) -> object:
        value = sig.parameters[name].default
        return getattr(value, "default", value)

    assert "policy" in sig.parameters
    assert sig.parameters["policy"].default is None
    assert default("scope") == "full_source"
    assert default("timeliness_clock") == "fixed"
    assert default("allow_missing_baseline") is False
    assert repr(sig.parameters["scope"].default) == "'full_source'"

    policy_params = {
        name: default(name) for name in sig.parameters if name not in ("self", "policy", "baseline")
    }
    assert policy_params == _CHECK_POLICY_DEFAULTS
    assert dp.ProfileReport.check.__doc__ is not None
    assert "policy:" in dp.ProfileReport.check.__doc__
    assert "default value" in dp.ProfileReport.check.__doc__


def test_explicit_keywords_override_policy_file_even_at_their_default(
    sample_csv: Path, rich_datasets: dict[str, Path], tmp_path: Path
) -> None:
    """Every keyword the caller passes wins over the file, whatever its value (#1635)."""
    path = tmp_path / "policy.json"
    wrong: list[str] = []

    # scope: a truncated scan passes under the file's "observed", and is
    # inconclusive under an explicit "full_source".
    capped = dp.profile_file(sample_csv, max_rows=2)
    path.write_text('{"max_null_count": {"id": 0}, "scope": "observed"}', encoding="utf-8")
    explicit = capped.check(policy=path, scope="full_source")
    if (explicit.scope, explicit.verdict) != ("full_source", "inconclusive"):
        wrong.append(f"scope: {explicit.scope} {explicit.verdict}")

    # allow_missing_baseline: an explicit False refuses a first run the file allows.
    report = dp.profile_file(sample_csv)
    path.write_text(
        '{"min_rows": 1, "max_null_count_increase": {"amount": 0}, "allow_missing_baseline": true}',
        encoding="utf-8",
    )
    try:
        report.check(policy=path, allow_missing_baseline=False)
        wrong.append("allow_missing_baseline: no error without a baseline")
    except ValueError as exc:
        if "pass baseline=ProfileReport.load" not in str(exc):
            wrong.append(f"allow_missing_baseline: {exc}")

    # forbid_removed_columns / forbid_added_columns: an explicit False drops
    # the file's column-set rule.
    narrow = dp.profile({"a": [1, 2]})
    wide = dp.profile({"a": [1, 2], "b": [1, 2]})
    path.write_text('{"min_rows": 1, "forbid_removed_columns": true}', encoding="utf-8")
    removed = (
        narrow.check(policy=path, baseline=wide).verdict,
        narrow.check(policy=path, baseline=wide, forbid_removed_columns=False).verdict,
    )
    if removed != ("fail", "pass"):
        wrong.append(f"forbid_removed_columns: file, explicit False = {removed}")
    path.write_text('{"min_rows": 1, "forbid_added_columns": true}', encoding="utf-8")
    added = (
        wide.check(policy=path, baseline=narrow).verdict,
        wide.check(policy=path, baseline=narrow, forbid_added_columns=False).verdict,
    )
    if added != ("fail", "pass"):
        wrong.append(f"forbid_added_columns: file, explicit False = {added}")

    # timeliness_clock: an explicit "fixed" replaces the file's "rolling".
    rolling_today = dp.profile_file(rich_datasets["rich_current"], temporal_columns=["event_date"])
    earlier_doc = json.loads(rolling_today.to_json())
    earlier_doc["quality"]["metrics"]["timeliness"]["clock"]["reference_date"] = "2026-01-01"
    rolling_yesterday = dp.ProfileReport.from_dict(earlier_doc)
    path.write_text(
        '{"max_quality_score_drop": 100, "timeliness_clock": "rolling"}', encoding="utf-8"
    )
    clock = rolling_today.check(policy=path, baseline=rolling_yesterday, timeliness_clock="fixed")
    if clock.verdict != "inconclusive":
        wrong.append(f"timeliness_clock: {clock.verdict}")

    # None still means "not passed": the file's value stays.
    path.write_text('{"min_rows": 1000000}', encoding="utf-8")
    if report.check(policy=path, min_rows=None).verdict != "fail":
        wrong.append("min_rows=None replaced the file's value")

    assert wrong == []


def test_policy_mapping_reads_through_the_strict_loader(sample_csv: Path, tmp_path: Path) -> None:
    """policy= takes a mapping, such as starter_policy(), with a file's rules (#1635)."""
    report = dp.profile_file(sample_csv)
    capped = dp.profile_file(sample_csv, max_rows=2)
    rules = {"max_null_count": {"id": 0}, "scope": "observed"}
    path = tmp_path / "policy.json"
    path.write_text(json.dumps(rules), encoding="utf-8")
    assert capped.check(policy=rules).to_dict() == capped.check(policy=path).to_dict()
    assert capped.check(policy=rules, scope="full_source").verdict == "inconclusive"

    starter = report.starter_policy()
    assert report.check(policy=starter, baseline=report).verdict == "pass"

    with pytest.raises(ValueError, match="<policy mapping>.*min_rowz"):
        report.check(policy={"min_rowz": 1})
    with pytest.raises(ValueError, match="<policy mapping>.*promote"):
        report.check(policy={"min_rows": 1, "promote": "accepted.json"})
    for bad in ({"min_rows": Path("x")}, {"max_quality_score_drop": float("nan")}):
        with pytest.raises(TypeError, match="policy mapping must hold JSON values"):
            report.check(policy=bad)
    for bad_keys, where in (
        ({"max_null_count": {1: 0}}, r"policy\['max_null_count'\]\[1\]"),
        ({"max_null_count": {True: 0}}, r"policy\['max_null_count'\]\[True\]"),
        ({"unique_columns": [{None: 1}]}, r"policy\['unique_columns'\]\[0\]\[None\]"),
    ):
        with pytest.raises(TypeError, match=rf"keys must be strings.*{where}"):
            report.check(policy=bad_keys)


def test_policy_mapping_reads_nested_mappings_like_a_file() -> None:
    from types import MappingProxyType

    report = dp.profile({"x": [1]})
    nested = report.check(policy={"min_value": MappingProxyType({"x": 0})})
    assert nested.verdict == report.check(min_value={"x": 0}).verdict == "pass"
    with pytest.raises(TypeError, match="keys must be strings"):
        report.check(policy={"min_value": MappingProxyType({1: 0})})
    with pytest.raises(TypeError, match="JSON values"):
        report.check(policy={"min_value": {"x": object()}})


def test_policy_mapping_that_contains_itself_is_refused() -> None:
    from types import MappingProxyType

    report = dp.profile({"x": [1]})
    looped: dict[str, object] = {}
    looped["x"] = looped
    with pytest.raises(TypeError, match=r"policy\['min_value'\]\['x'\] contains itself"):
        report.check(policy={"min_value": looped})
    proxied: dict[str, object] = {}
    proxied["x"] = MappingProxyType(proxied)
    with pytest.raises(TypeError, match="contains itself"):
        report.check(policy={"min_value": proxied})
    listed: list[object] = []
    listed.append(listed)
    with pytest.raises(TypeError, match="contains itself"):
        report.check(policy={"forbid_value_changes": listed})
    shared = {"x": 1}
    assert report.check(policy={"min_value": shared, "max_value": shared}).verdict == "pass"
