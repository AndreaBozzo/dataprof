"""The quality-gate contract, asserted against the shared fixture (#376).

``tests/fixtures/quality_gate_parity.json`` states one CSV, a set of profiling
options, a policy, and the exact result document for each case. This file
asserts the Python evaluator against it and ``tests/it/quality_gate_parity.rs``
asserts the Rust one against the same file, so changing either implementation
alone fails that layer's test.

``documents`` and ``invalid_documents`` hold policy files as text (#1404): each
one reaches the same verdict and checks, or the same message, from Rust, from
``check()`` and from ``python -m dataprof.check``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from dataprof.check import __main__ as entrypoint

FIXTURE = Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "quality_gate_parity.json"


def _fixture() -> dict[str, Any]:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def _generated_csv(rows: int) -> str:
    """The fixture's second input, stated as a rule rather than as bytes.

    It has to exceed the quality reservoir (10,000 values per column) for the
    sampled-metric cases to mean anything, which is too much CSV to commit.
    Both layers build it from this same rule, so they profile the same file.
    """
    body = "".join(f"K-{n},{n % 7}\n" for n in range(rows))
    return f"key,bucket\n{body}"


def _profile(paths: dict[str, Path], options: dict[str, Any]):
    """Map the fixture's option names onto this layer's spelling of them."""
    kwargs: dict[str, Any] = {}
    if "metrics" in options:
        kwargs["metrics"] = options["metrics"]
    if "columns" in options:
        kwargs["columns"] = options["columns"]
    if "max_rows" in options:
        kwargs["stop_condition"] = dp.StopCondition.max_rows(options["max_rows"])
    if "duplicate_rows_exact_limit" in options:
        kwargs["duplicate_rows_exact_limit"] = options["duplicate_rows_exact_limit"]
    return dp.profile_file(paths[options.get("input", "orders")], **kwargs)


@pytest.fixture(scope="module")
def cases() -> list[dict[str, Any]]:
    loaded = _fixture()["cases"]
    assert loaded, "fixture states no case"
    return loaded


@pytest.fixture(scope="module")
def csv_paths(tmp_path_factory) -> dict[str, Path]:
    document = _fixture()
    directory = tmp_path_factory.mktemp("gate")
    paths = {"orders": directory / "orders.csv", "generated": directory / "generated.csv"}
    paths["orders"].write_text(document["csv"], encoding="utf-8")
    paths["generated"].write_text(_generated_csv(document["generated_rows"]), encoding="utf-8")
    return paths


def test_python_gate_matches_the_shared_fixture(
    csv_paths: dict[str, Path], cases: list[dict[str, Any]]
):
    for case in cases:
        report = _profile(csv_paths, case["options"])
        result = report.check(**case["policy"])
        document = result.to_dict()
        # Provenance, compared on its own: the build differs between the two
        # sides of the parity check, and is no part of the decision (#1063).
        assert document.pop("generator") == report.generator, case["name"]
        assert document.pop("source_identity") == report.source_identity, case["name"]
        assert document == case["expected"], f"{case['name']}: {case['why']}"


def _run_entrypoint(
    source: Path, policy: str, tmp_path: Path, capsys: pytest.CaptureFixture[str], *flags: str
) -> tuple[int, dict[str, Any], Path]:
    path = tmp_path / "policy.json"
    path.write_text(policy, encoding="utf-8")
    code = entrypoint.main([str(source), "--policy", str(path), "--json", *flags])
    return code, json.loads(capsys.readouterr().out), path


def test_the_entrypoint_matches_the_shared_fixture(
    csv_paths: dict[str, Path],
    cases: list[dict[str, Any]],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
):
    ran = 0
    for case in cases:
        options = dict(case["options"])
        source = csv_paths[options.pop("input", "orders")]
        if "columns" in options:
            continue  # The entrypoint has no column selection.
        flags = [f"--metric={name}" for name in options.pop("metrics", [])]
        flags += [f"--{name.replace('_', '-')}={value}" for name, value in options.items()]
        _, document, _ = _run_entrypoint(
            source, json.dumps(case["policy"]), tmp_path, capsys, *flags
        )
        document.pop("generator")
        document.pop("source_identity")
        assert document == case["expected"], f"{case['name']}: {case['why']}"
        ran += 1
    assert ran >= len(cases) - 1


def _summary(result: dict[str, Any]) -> dict[str, Any]:
    checks = []
    for check in result["checks"]:
        subject = check.get("column") or check.get("dimension") or check.get("finding")
        checks.append(f"{check['code']}{f'[{subject}]' if subject else ''}: {check['status']}")
    return {"verdict": result["verdict"], "checks": checks}


@pytest.mark.parametrize("case", _fixture()["documents"], ids=lambda case: case["name"])
def test_one_policy_file_gives_one_verdict(
    case: dict[str, Any],
    csv_paths: dict[str, Path],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
):
    source = csv_paths["orders"]
    # The entrypoint allows a missing baseline only where it was told to look.
    flags = (
        ["--baseline", str(tmp_path / "missing.json")]
        if "allow_missing_baseline" in case["text"]
        else []
    )
    _, from_file, _ = _run_entrypoint(source, case["text"], tmp_path, capsys, *flags)
    assert _summary(from_file) == case["expected"]

    report = dp.profile_file(source, unique_keys=case.get("unique_keys"))
    assert _summary(report.check(**json.loads(case["text"])).to_dict()) == case["expected"]


@pytest.mark.parametrize("case", _fixture()["invalid_documents"], ids=lambda case: case["name"])
def test_one_invalid_policy_file_gives_one_error(
    case: dict[str, Any],
    csv_paths: dict[str, Path],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
):
    source = csv_paths["orders"]
    code, document, path = _run_entrypoint(source, case["text"], tmp_path, capsys)
    error = document["error"]
    assert (code, error["kind"], error["path"]) == (3, "policy", str(path))
    assert error["message"].endswith(case["error"])

    # A mapping cannot repeat a key, and Python itself refuses an unknown one.
    if case["name"] in ("unknown_key", "duplicate_key", "duplicate_nested_key"):
        return
    with pytest.raises(ValueError) as caught:
        dp.profile_file(source).check(**json.loads(case["text"]))
    assert str(caught.value) == case["error"]


def test_every_case_the_ticket_asks_for_is_covered(cases: list[dict[str, Any]]):
    """The fixture is the coverage claim, so state what it must contain.

    A parity fixture that quietly lost its capped-input or projected-columns
    case would still pass on both sides while guarding nothing.
    """
    verdicts = {case["expected"]["verdict"] for case in cases}
    assert verdicts == {"pass", "fail", "inconclusive"}

    coverage = {case["expected"]["evidence"]["coverage"] for case in cases}
    assert coverage == {"complete", "incomplete"}

    reasons = {
        check.get("reason")
        for case in cases
        for check in case["expected"]["checks"]
        if check["status"] == "not_evaluated"
    }
    assert reasons == {
        "quality_unavailable",
        "not_assessed",
        "column_not_profiled",
        "evidence_incomplete",
        "finding_not_evaluated",
    }

    # A forbidden finding (#1066) decided each way a scan's reach allows:
    # failed and passed on a complete scan, a witnessed finding failing a
    # capped one, a share finding left undecided by it, and a finding about
    # the read decided on it.
    forbidden = {
        (check["finding"], check["status"], case["options"].get("max_rows") is not None)
        for case in cases
        for check in case["expected"]["checks"]
        if check["code"] == "forbid_finding" and case["expected"]["scope"] == "full_source"
    }
    assert {
        ("duplicate_rows", "failed", False),
        ("null_heavy", "passed", False),
        ("duplicate_rows", "failed", True),
        ("null_heavy", "not_evaluated", True),
        ("partial_scan", "failed", True),
    } <= forbidden
    # A complete scan whose share finding read a retained value sample (#1255
    # review) comes only from a stored report since lexical forms (#788) and
    # patterns (#1444) count every value read; the fixture profiles live
    # data, so test_exact_type_counters.py holds that case.

    # A violation witnessed under incomplete coverage: the one case where a
    # partial scan still decides a full-source requirement.
    assert any(
        case["expected"]["verdict"] == "fail"
        and case["expected"]["evidence"]["coverage"] == "incomplete"
        and case["expected"]["scope"] == "full_source"
        for case in cases
    )

    # The other half of that rule: the same incomplete evidence is decidable
    # once the policy asks about what was measured rather than the source.
    assert any(
        case["expected"]["verdict"] == "pass"
        and case["expected"]["evidence"]["coverage"] == "incomplete"
        and case["expected"]["scope"] == "observed"
        for case in cases
    )

    # A metric sampled on a source that was read in full. Without this the two
    # implementations can disagree on sampled-dimension handling while every
    # other case still matches, because truncation reaches the same verdict by
    # a different route.
    assert any(
        check["evidence"].get("reason") == "quality_sampled"
        and case["expected"]["evidence"]["coverage"] == "complete"
        for case in cases
        for check in case["expected"]["checks"]
    )

    # A sampled score decided on its whole-source interval, and one whose
    # minimum falls inside it. Both layers read the same recorded bounds, so
    # without these they could disagree on which side of the interval decides.
    bounded = [
        check
        for case in cases
        for check in case["expected"]["checks"]
        if "bounds" in check and case["expected"]["scope"] == "full_source"
    ]
    assert {check["status"] for check in bounded} >= {"passed", "not_evaluated"}
