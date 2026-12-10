"""Baseline-relative date-lag freshness gate, ``max_date_lag_increase`` (#1533).

``tests/it/date_lag_gate.rs`` is the Rust twin. Here we cover the Python
``check()`` and ``for_promotion()`` APIs, ``python -m dataprof.check`` CLI flags
and policy JSON validation, rolling ``--promote`` runs across multiple steps,
a pre-0.16 baseline without ``date_lag_days``, and partial-read / slash-date
evidence rules.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

import dataprof as dp
import jsonschema
import pytest
from dataprof.check import __main__ as entrypoint

REPO_ROOT = Path(__file__).resolve().parents[2]


def _write_csv(path: Path, dates: list[str], *, column: str = "published_at") -> Path:
    body = f"{column},x\n" + "".join(f"{d},{i}\n" for i, d in enumerate(dates))
    path.write_text(body, encoding="utf-8")
    return path


def _lag_check(result: dp.QualityGateResult) -> dp.QualityCheck:
    (check,) = [c for c in result.checks if c.code == "max_date_lag_increase"]
    return check


@pytest.fixture(scope="module")
def schema_validator() -> Any:
    path = REPO_ROOT / "docs/schema/gate-result.v1.schema.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    jsonschema.Draft202012Validator.check_schema(schema)
    return jsonschema.Draft202012Validator(schema)


def test_rolling_cli_promote_catches_stalled_feed_across_steps(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    schema_validator: Any,
) -> None:
    baseline_path = tmp_path / "baseline.json"
    feed = tmp_path / "feed.csv"

    def run(ref_date: str) -> tuple[int, dict[str, Any]]:
        rc = entrypoint.main(
            [
                str(feed),
                "--baseline",
                str(baseline_path),
                "--allow-missing-baseline",
                "--promote",
                str(baseline_path),
                "--min-rows",
                "1",
                "--max-date-lag-increase",
                "published_at=2",
                "--reference-date",
                ref_date,
                "--json",
            ]
        )
        out = capsys.readouterr().out
        doc = json.loads(out)
        schema_validator.validate(doc)
        return rc, doc

    # Step 0 (2026-06-10): first run without baseline -> passes on min_rows and promotes lag=3.
    _write_csv(feed, ["2026-06-05", "2026-06-07"])
    rc0, doc0 = run("2026-06-10")
    assert rc0 == 0
    assert doc0["verdict"] == "pass"
    assert doc0["baseline_missing"] is True
    assert json.loads(baseline_path.read_text(encoding="utf-8"))["date_lag_days"] == {
        "published_at": 3
    }

    # Step 1 (2026-06-11): stalled at 2026-06-07 (lag 4, +1 <= 2) -> passes, promotes carried lag=3.
    rc1, doc1 = run("2026-06-11")
    assert rc1 == 0
    assert doc1["verdict"] == "pass"
    assert json.loads(baseline_path.read_text(encoding="utf-8"))["date_lag_days"] == {
        "published_at": 3
    }

    # Step 2 (2026-06-12): still stalled (lag 5, +2 <= 2) -> passes, still carries lag=3.
    rc2, doc2 = run("2026-06-12")
    assert rc2 == 0
    assert doc2["verdict"] == "pass"
    assert json.loads(baseline_path.read_text(encoding="utf-8"))["date_lag_days"] == {
        "published_at": 3
    }
    promoted_before_fail = baseline_path.read_text(encoding="utf-8")

    # Step 3 (2026-06-13): still stalled (lag 6, +3 > 2) -> FAILS and leaves baseline untouched.
    rc3, doc3 = run("2026-06-13")
    assert rc3 == 1
    assert doc3["verdict"] == "fail"
    (check3,) = [c for c in doc3["checks"] if c["code"] == "max_date_lag_increase"]
    assert check3["status"] == "failed"
    assert check3["observed"] == 6
    assert check3["baseline"]["observed"] == 3
    assert check3["baseline"]["change"] == 3
    assert baseline_path.read_text(encoding="utf-8") == promoted_before_fail

    # Step 4 (2026-06-13 recovery): feed advances to 2026-06-10 (lag 3, +0 <= 2) -> PASSES.
    _write_csv(feed, ["2026-06-05", "2026-06-10"])
    rc4, doc4 = run("2026-06-13")
    assert rc4 == 0
    assert doc4["verdict"] == "pass"
    assert json.loads(baseline_path.read_text(encoding="utf-8"))["date_lag_days"] == {
        "published_at": 3
    }


def test_stable_publication_lag_passes_in_python_api(tmp_path: Path, schema_validator: Any) -> None:
    csv_path = _write_csv(tmp_path / "lag.csv", ["2026-05-01", "2026-05-11"])
    baseline = dp.profile_file(csv_path, reference_date="2026-06-10")

    for newest, ref_date in [
        ("2026-05-12", "2026-06-11"),
        ("2026-05-13", "2026-06-12"),
        ("2026-05-13", "2026-06-13"),  # 1-day stall (+1 <= 2)
        ("2026-05-15", "2026-06-14"),  # recovers to lag 30
    ]:
        _write_csv(csv_path, ["2026-05-01", newest])
        current = dp.profile_file(csv_path, reference_date=ref_date)
        result = current.check(baseline=baseline, max_date_lag_increase={"published_at": 2})
        schema_validator.validate(result.to_dict())
        assert result.verdict == "pass"
        baseline = current.for_promotion(baseline)


def test_pre_0_16_baseline_without_date_lag_days_is_inconclusive(
    tmp_path: Path, schema_validator: Any
) -> None:
    base_csv = _write_csv(tmp_path / "base.csv", ["2026-06-05", "2026-06-07"])
    base_report = dp.profile_file(base_csv, reference_date="2026-06-10")
    doc = json.loads(base_report.to_json())
    assert "date_lag_days" in doc
    del doc["date_lag_days"]
    legacy_path = tmp_path / "legacy_0_15.json"
    legacy_path.write_text(json.dumps(doc), encoding="utf-8")
    legacy_baseline = dp.ProfileReport.load(legacy_path)

    cur_csv = _write_csv(tmp_path / "cur.csv", ["2026-06-05", "2026-06-08"])
    current = dp.profile_file(cur_csv, reference_date="2026-06-11")
    result = current.check(baseline=legacy_baseline, max_date_lag_increase={"published_at": 2})
    schema_validator.validate(result.to_dict())
    assert result.verdict == "inconclusive"
    check = _lag_check(result)
    assert check.status == "not_evaluated"
    assert check.reason == {"reason": "not_in_baseline"}
    assert check.observed == 3
    assert check.baseline is not None and check.baseline["observed"] is None


def test_partial_read_and_slash_date_ambiguity(tmp_path: Path) -> None:
    base_csv = _write_csv(tmp_path / "base.csv", ["2026-06-01", "2026-06-07"])
    baseline = dp.profile_file(base_csv, reference_date="2026-06-10")

    partial_csv = _write_csv(tmp_path / "partial.csv", ["2026-06-01", "2026-06-10"])
    partial = dp.profile_file(partial_csv, reference_date="2026-06-11", max_rows=1)

    res_full = partial.check(baseline=baseline, max_date_lag_increase={"published_at": 2})
    assert res_full.verdict == "inconclusive"
    check_full = _lag_check(res_full)
    assert check_full.reason == {"reason": "evidence_incomplete", "gap": "truncated"}

    res_obs = partial.check(
        baseline=baseline, max_date_lag_increase={"published_at": 2}, scope="observed"
    )
    assert res_obs.verdict == "fail"

    # Ambiguous slash dates on a partial read disclose slash-date order uncertainty.
    slash_base_csv = _write_csv(tmp_path / "slash_base.csv", ["01/02/2026", "02/03/2026"])
    slash_base = dp.profile_file(slash_base_csv, reference_date="2026-03-05")
    slash_cur_csv = _write_csv(tmp_path / "slash_cur.csv", ["03/03/2026", "01/02/2026"])
    slash_cur = dp.profile_file(slash_cur_csv, reference_date="2026-03-06", max_rows=1)
    res_slash = slash_cur.check(baseline=slash_base, max_date_lag_increase={"published_at": 2})
    assert res_slash.verdict == "inconclusive"
    assert "slash dates" in _lag_check(res_slash).message


def test_policy_validation_and_cli_policy_file_override(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    csv_path = _write_csv(tmp_path / "data.csv", ["2026-06-05", "2026-06-07"])
    baseline = dp.profile_file(csv_path, reference_date="2026-06-10")
    current = dp.profile_file(csv_path, reference_date="2026-06-13")

    with pytest.raises(ValueError, match="no '\\*' form"):
        current.check(baseline=baseline, max_date_lag_increase={"*": 2})
    with pytest.raises(ValueError, match="whole number of days"):
        current.check(baseline=baseline, max_date_lag_increase={"published_at": -1})
    with pytest.raises(ValueError, match="whole number of days"):
        current.check(baseline=baseline, max_date_lag_increase={"published_at": True})  # type: ignore[dict-item]
    with pytest.raises(ValueError, match="needs a baseline report"):
        current.check(max_date_lag_increase={"published_at": 2})
    with pytest.raises(TypeError, match="ProfileReport"):
        current.for_promotion(cast(Any, "not-a-report"))

    # Policy file sets tolerance=2 (fails at +3); CLI flag overrides to 5 (passes).
    baseline_path = tmp_path / "baseline.json"
    baseline.save(baseline_path)
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(
        json.dumps({"max_date_lag_increase": {"published_at": 2}}), encoding="utf-8"
    )

    rc_fail = entrypoint.main(
        [
            str(csv_path),
            "--baseline",
            str(baseline_path),
            "--policy",
            str(policy_path),
            "--reference-date",
            "2026-06-13",
            "--json",
        ]
    )
    capsys.readouterr()
    assert rc_fail == 1

    rc_pass = entrypoint.main(
        [
            str(csv_path),
            "--baseline",
            str(baseline_path),
            "--policy",
            str(policy_path),
            "--max-date-lag-increase",
            "published_at=5",
            "--reference-date",
            "2026-06-13",
            "--json",
        ]
    )
    capsys.readouterr()
    assert rc_pass == 0
