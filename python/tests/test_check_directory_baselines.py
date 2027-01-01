"""Checkpoint layout and output validation for several sources and datasets (#1535, #1715)."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, NamedTuple

import dataprof as dp
import pytest
from dataprof.check import __main__ as entrypoint


class Run(NamedTuple):
    code: int
    document: dict[str, Any]
    stderr: str


@pytest.fixture
def check(capsys: pytest.CaptureFixture[str]):
    def run(*args: str | Path) -> Run:
        try:
            code = entrypoint.main([*(str(arg) for arg in args), "--json"])
        except SystemExit as exc:
            assert isinstance(exc.code, int)
            code = exc.code
        out, err = capsys.readouterr()
        return Run(code, json.loads(out), err)

    return run


@pytest.fixture
def layout(tmp_path: Path) -> tuple[Path, Path]:
    """Two sources of ten rows each, and the directory for their baselines."""
    drop = tmp_path / "drop"
    _write(drop / "orders.csv", 10)
    _write(drop / "customers.csv", 10)
    return drop, tmp_path / "baselines"


def _write(path: Path, rows: int) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    body = "".join(f"{i},2026-06-{1 + i % 28:02}\n" for i in range(rows))
    path.write_text(f"id,day\n{body}", encoding="utf-8")
    return path


def _link_directory(link: Path, target: Path) -> None:
    if sys.platform == "win32":
        # A junction needs no privilege, unlike a symlink.
        import _winapi

        _winapi.CreateJunction(str(target), str(link))
    else:
        link.symlink_to(target, target_is_directory=True)


def _checkpoint(baselines: Path) -> tuple[str | Path, ...]:
    return ("--baseline", baselines, "--allow-missing-baseline", "--promote", baselines)


def _saved(directory: Path) -> dict[str, bytes]:
    return {
        path.relative_to(directory).as_posix(): path.read_bytes()
        for path in directory.rglob("*")
        if path.is_file()
    }


def test_first_run_saves_one_report_per_source_and_the_next_compares(check, layout):
    drop, baselines = layout
    rules = (*_checkpoint(baselines), "--max-row-drop", "5")
    first = check(drop, *rules)
    assert first.code == 0, first
    assert sorted(_saved(baselines)) == ["customers.csv.json", "orders.csv.json"]
    assert [entry["baseline"] for entry in first.document["sources"]] == [None, None]
    assert first.document["promotion"]["status"] == "saved"
    assert first.document["missing"] == []

    # Each source is compared with its own baseline.
    _write(drop / "orders.csv", 12)
    second = check(drop, *rules)
    assert second.code == 0, second
    assert [entry["baseline"] for entry in second.document["sources"]] == [
        str(baselines / "customers.csv.json"),
        str(baselines / "orders.csv.json"),
    ]
    assert dp.ProfileReport.load(baselines / "orders.csv.json").rows == 12
    assert dp.ProfileReport.load(baselines / "customers.csv.json").rows == 10

    # Files named one by one find the baselines the directory run saved.
    third = check(drop / "orders.csv", drop / "customers.csv", *rules)
    assert third.code == 0, third
    assert all(entry["baseline"] for entry in third.document["sources"])


@pytest.mark.parametrize("problem", ["fail", "inconclusive", "input error", "baseline error"])
def test_nothing_is_promoted_unless_every_source_passes(check, layout, problem: str):
    drop, baselines = layout
    assert check(drop, *_checkpoint(baselines), "--max-row-drop", "5").code == 0
    _write(drop / "customers.csv", 20)
    if problem == "fail":
        _write(drop / "orders.csv", 2)
    elif problem == "inconclusive":
        (drop / "orders.csv").write_text("other\n" + "1\n" * 10, encoding="utf-8")
    elif problem == "input error":
        (drop / "orders.csv").rename(drop / "orders.parquet")
        (baselines / "orders.csv.json").rename(baselines / "orders.parquet.json")
    else:
        (baselines / "orders.csv.json").write_text("{", encoding="utf-8")
    before = _saved(baselines)

    result = check(drop, *_checkpoint(baselines), "--max-row-drop", "5", "--max-null", "id=0")
    want = {"fail": (1, "fail"), "inconclusive": (2, "inconclusive")}.get(problem, (3, "error"))
    assert (result.code, result.document["verdict"]) == want, result
    assert result.document["promotion"]["status"] == "withheld"
    assert _saved(baselines) == before
    # The other source is still checked.
    assert result.document["sources"][0]["result"]["verdict"] == "pass"
    if problem == "baseline error":
        assert result.document["sources"][1]["error"]["kind"] == "baseline"


def test_a_source_without_a_baseline_needs_the_opt_in(check, layout):
    drop, baselines = layout
    absent = check(drop, "--baseline", baselines, "--max-row-drop", "5")
    assert absent.code == 3
    assert absent.document["error"]["kind"] == "baseline"

    assert check(drop, *_checkpoint(baselines), "--max-row-drop", "5").code == 0
    _write(drop / "new.csv", 3)
    strict = check(drop, "--baseline", baselines, "--max-row-drop", "5")
    assert strict.code == 3
    by_path = {Path(entry["path"]).name: entry for entry in strict.document["sources"]}
    assert by_path["new.csv"]["error"]["kind"] == "baseline"
    assert "--allow-missing-baseline" in by_path["new.csv"]["error"]["message"]
    assert by_path["orders.csv"]["result"]["verdict"] == "pass"

    # The opt-in covers the new source only: the others are still compared.
    _write(drop / "orders.csv", 2)
    opted_in = check(drop, *_checkpoint(baselines), "--max-row-drop", "5")
    assert opted_in.code == 1
    by_path = {Path(entry["path"]).name: entry for entry in opted_in.document["sources"]}
    assert by_path["new.csv"]["result"]["verdict"] == "pass"
    assert by_path["orders.csv"]["result"]["verdict"] == "fail"


def test_a_baseline_whose_source_is_gone_is_not_a_pass(check, layout):
    drop, baselines = layout
    assert check(drop, *_checkpoint(baselines), "--max-row-drop", "5").code == 0
    # Not a baseline of anything a run would pick up.
    (baselines / "notes.json").write_text("{}", encoding="utf-8")
    before = _saved(baselines)
    (drop / "orders.csv").unlink()

    result = check(drop, *_checkpoint(baselines), "--max-row-drop", "5")
    assert (result.code, result.document["verdict"]) == (2, "inconclusive"), result
    assert result.document["missing"] == [
        {"name": "orders.csv", "baseline": str(baselines / "orders.csv.json")}
    ]
    assert result.document["promotion"]["status"] == "withheld"
    assert "missing: orders.csv" in result.stderr
    assert _saved(baselines) == before

    # A failure outranks it.
    _write(drop / "customers.csv", 1)
    assert check(drop, *_checkpoint(baselines), "--max-row-drop", "5").code == 1
    _write(drop / "customers.csv", 10)

    (baselines / "orders.csv.json").unlink()
    assert check(drop, *_checkpoint(baselines), "--max-row-drop", "5").code == 0


def test_subdirectories_keep_their_relative_path(check, layout):
    drop, baselines = layout
    _write(drop / "it" / "orders.csv", 4)
    assert check(drop, "-r", *_checkpoint(baselines), "--max-row-drop", "5").code == 0
    assert sorted(_saved(baselines)) == [
        "customers.csv.json",
        "it/orders.csv.json",
        "orders.csv.json",
    ]
    # Without --recursive the run no longer reaches that source.
    flat = check(drop, "--baseline", baselines, "--max-row-drop", "5")
    assert flat.code == 2
    assert [entry["name"] for entry in flat.document["missing"]] == ["it/orders.csv"]


@pytest.mark.parametrize("name", ["baselines", "baselines.json"])
def test_one_file_with_a_directory_reads_as_several_sources(check, tmp_path: Path, name: str):
    source = _write(tmp_path / "drop" / "orders.csv", 10)
    baselines = tmp_path / name
    baselines.mkdir()
    result = check(source, *_checkpoint(baselines))
    assert result.code == 0, result
    assert len(result.document["sources"]) == 1
    assert list(_saved(baselines)) == ["orders.csv.json"]


def test_flat_scan_can_promote_to_an_unscanned_subdirectory(check, layout):
    drop, _ = layout
    baselines = drop / "baselines"
    args = (drop, "--min-rows", "1", "--promote", baselines)
    first = check(*args)
    assert first.code == 0, first
    before = _saved(baselines)
    assert sorted(before) == ["customers.csv.json", "orders.csv.json"]
    flat = check(*args)
    assert flat.code == 0, flat
    recursive = check(*args, "--recursive")
    assert recursive.code == 3
    assert recursive.document["error"]["kind"] == "argument"
    assert "must be separate" in recursive.document["error"]["message"]
    assert sorted(_saved(baselines)) == sorted(before)


def test_the_starter_policy_is_derived_per_source(check, layout):
    drop, baselines = layout
    _write(drop / "orders.csv", 100)
    first = check(drop, *_checkpoint(baselines))
    assert first.code == 0, first
    second = check(drop, *_checkpoint(baselines))
    assert second.code == 0, second
    rows = {
        Path(entry["path"]).name: {check["code"] for check in entry["result"]["checks"]}
        for entry in second.document["sources"]
    }
    # `id` has enough distinct rows for a key rule in one source only.
    assert "max_row_count_drop" in rows["customers.csv"] & rows["orders.csv"]
    assert "unique_column" in rows["orders.csv"] - rows["customers.csv"]


def test_promote_in_the_policy_file_can_name_a_directory(check, layout, tmp_path: Path):
    drop, baselines = layout
    policy = tmp_path / "policy.json"
    policy.write_text(
        json.dumps(
            {
                "max_row_count_drop": 5,
                "allow_missing_baseline": True,
                "promote": str(baselines),
            }
        ),
        encoding="utf-8",
    )
    result = check(drop, "--policy", policy, "--baseline", baselines)
    assert result.code == 0, result
    assert len(_saved(baselines)) == 2


def test_a_failed_write_restores_every_baseline(check, layout, monkeypatch: pytest.MonkeyPatch):
    drop, baselines = layout
    assert check(drop, *_checkpoint(baselines)).code == 0
    _write(drop / "new.csv", 5)
    before = _saved(baselines)
    real_replace = os.replace

    def fail_on_orders(src: Any, dst: Any) -> None:
        # The last of three: the other two are already replaced.
        if Path(dst).name == "orders.csv.json":
            raise OSError(28, "No space left on device")
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", fail_on_orders)
    for name in ("customers.csv", "orders.csv"):
        _write(drop / name, 11)
    result = check(drop, *_checkpoint(baselines))
    assert (result.code, result.document["verdict"]) == (3, "error"), result
    assert result.document["promotion"]["status"] == "error"
    assert "No space left" in result.document["promotion"]["message"]
    # Including new.csv.json, saved before the failure and removed again.
    assert _saved(baselines) == before


def test_a_failed_restore_does_not_stop_the_others(check, layout, monkeypatch: pytest.MonkeyPatch):
    """customers and new are replaced, orders fails, then new cannot be restored."""
    drop, baselines = layout
    _write(drop / "new.csv", 10)
    assert check(drop, *_checkpoint(baselines)).code == 0
    before = _saved(baselines)
    real_replace = os.replace
    calls: list[str] = []

    def fail(src: Any, dst: Any) -> None:
        name = Path(dst).name
        calls.append(name)
        if name == "orders.csv.json" or (name == "new.csv.json" and calls.count(name) > 1):
            raise OSError(5, "Input/output error")
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", fail)
    for name in ("customers.csv", "new.csv", "orders.csv"):
        _write(drop / name, 11)
    result = check(drop, *_checkpoint(baselines))
    assert result.code == 3
    after = _saved(baselines)
    assert after["customers.csv.json"] == before["customers.csv.json"]
    kept = [name for name in after if name not in before]
    assert len(kept) == 1, kept
    assert after[kept[0]] == before["new.csv.json"]
    assert kept[0] in result.document["promotion"]["message"]


def test_links_in_the_baseline_directory(check, layout, tmp_path: Path):
    drop, baselines = layout
    _write(drop / "it" / "orders.csv", 10)
    _write(drop / "fr" / "orders.csv", 12)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    baselines.mkdir()
    _link_directory(baselines / "it", elsewhere)
    assert check(drop, "-r", *_checkpoint(baselines)).code == 0
    assert list(_saved(elsewhere)) == ["orders.csv.json"]

    # A source whose baseline sits behind the link can go missing, and a link
    # back to the top does not trap the search.
    _link_directory(elsewhere / "loop", baselines)
    (drop / "it" / "orders.csv").unlink()
    gone = check(drop, "-r", *_checkpoint(baselines))
    assert gone.code == 2, gone
    assert [entry["name"] for entry in gone.document["missing"]] == ["it/orders.csv"]
    # rglob() follows a junction on Python 3.11, so the loop goes first.
    loop = elsewhere / "loop"
    loop.rmdir() if sys.platform == "win32" else loop.unlink()

    # Two names that lead to one file cannot both be saved.
    shared = tmp_path / "shared"
    shared.mkdir()
    _link_directory(shared / "it", elsewhere)
    _link_directory(shared / "fr", elsewhere)
    _write(drop / "it" / "orders.csv", 10)
    before = _saved(elsewhere)
    result = check(drop, "-r", "--min-rows", "1", "--promote", shared)
    assert result.code == 3
    assert "would save two reports to one file" in result.document["error"]["message"]
    assert _saved(elsewhere) == before


def test_a_capped_read_is_promoted_when_no_rule_needs_the_rest(check, tmp_path: Path):
    source = _write(tmp_path / "drop" / "orders.csv", 2_000)
    accepted = tmp_path / "accepted.json"
    rules = ("--max-rows", "5", "--forbid-removed-columns")
    codes = [check(source, *_checkpoint(accepted), *rules).code for _ in range(2)]
    assert codes == [0, 0]


def test_a_report_file_and_directory_of_one_name_clash(check, layout):
    drop, baselines = layout
    _write(drop / "orders.csv.json" / "x.csv", 3)
    result = check(drop, "-r", *_checkpoint(baselines))
    assert result.code == 3
    assert "a directory of that name" in result.document["error"]["message"]
    assert not baselines.exists()


def test_a_link_cannot_lead_a_report_among_the_sources(check, layout):
    drop, baselines = layout
    _write(drop / "it" / "orders.csv", 3)
    baselines.mkdir()
    _link_directory(baselines / "it", drop / "it")
    result = check(drop, "-r", *_checkpoint(baselines))
    assert result.code == 3
    assert "among the sources" in result.document["error"]["message"]
    assert not (drop / "it" / "orders.csv.json").exists()


def test_a_dangling_directory_link_is_not_a_first_run(check, layout, tmp_path: Path):
    drop, baselines = layout
    _write(drop / "it" / "orders.csv", 3)
    target = tmp_path / "gone"
    target.mkdir()
    baselines.mkdir()
    _link_directory(baselines / "it", target)
    target.rmdir()
    result = check(drop, "-r", *_checkpoint(baselines))
    assert result.code == 3
    assert not target.exists()


def test_missing_sources_are_told_from_other_json_files(check, layout):
    """A baseline saved with --format counts later without it; a policy never does."""
    drop, baselines = layout
    _write(drop / "extra.dat", 4)
    assert check(drop, "--format", "csv", *_checkpoint(baselines)).code == 0
    policy = baselines / "policy.json"
    policy.write_text('{"min_rows": 1}', encoding="utf-8")
    kept = check(drop, "--format", "csv", "--policy", policy, *_checkpoint(baselines))
    assert (kept.code, kept.document["missing"]) == (0, []), kept
    plain = check(drop, *_checkpoint(baselines))
    assert plain.code == 2
    assert [entry["name"] for entry in plain.document["missing"]] == ["extra.dat"]


def test_a_failed_promotion_leaves_no_staged_files(check, layout):
    """A read-only baseline makes its staged copies read-only too."""
    drop, baselines = layout
    assert check(drop, *_checkpoint(baselines)).code == 0
    target = baselines / "orders.csv.json"
    target.chmod(0o400)
    before = _saved(baselines)
    result = check(drop, *_checkpoint(baselines))
    if sys.platform == "win32":
        assert result.code == 3
        assert _saved(baselines) == before
    assert sorted(_saved(baselines)) == sorted(before)
    target.chmod(0o600)


def test_names_that_differ_in_case_follow_the_file_system(check, layout):
    drop, baselines = layout
    assert check(drop, *_checkpoint(baselines)).code == 0
    (drop / "orders.csv").rename(drop / "renamed.csv")
    (drop / "renamed.csv").rename(drop / "Orders.csv")
    one_file = (baselines / "Orders.csv.json").exists()
    result = check(drop, *_checkpoint(baselines))
    missing = [entry["name"] for entry in result.document["missing"]]
    assert missing == ([] if one_file else ["orders.csv"])
    assert result.code == (0 if one_file else 2)


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs named pipes")
def test_a_named_pipe_beside_the_baselines_does_not_block(layout):
    drop, baselines = layout
    baselines.mkdir()
    getattr(os, "mkfifo")(baselines / "notes.json")
    command = [sys.executable, "-m", "dataprof.check", str(drop)]
    command += [str(arg) for arg in _checkpoint(baselines)]
    run = subprocess.run(command, capture_output=True, text=True, timeout=60, check=False)
    assert run.returncode == 0, run.stderr


def test_staged_names_do_not_grow_with_the_source_name(check, layout, monkeypatch):
    """A long name saved as one file must not be too long inside a directory."""
    drop, baselines = layout
    _write(drop / f"{'n' * 60}.csv", 3)
    staged: list[str] = []
    real_replace = os.replace

    def record(src: Any, dst: Any) -> None:
        if Path(dst).parent == Path(os.path.realpath(baselines)):
            staged.append(Path(src).name)
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", record)
    assert check(drop, *_checkpoint(baselines)).code == 0
    assert len(_saved(baselines)) == 3
    assert max(map(len, staged)) < 60, staged


def test_only_staged_names_are_left_out_of_the_missing_sources(check, layout):
    drop, baselines = layout
    _write(drop / ".orders.tmp", 5)
    rules = ("--format", "csv", *_checkpoint(baselines))
    assert check(drop, *rules).code == 0
    leftover = baselines / f".dataprof-staged-{'0' * 12}.json"
    leftover.write_bytes((baselines / "orders.csv.json").read_bytes())
    assert check(drop, *rules).code == 0
    (drop / ".orders.tmp").unlink()
    result = check(drop, *rules)
    assert [entry["name"] for entry in result.document["missing"]] == [".orders.tmp"]


@pytest.mark.parametrize("several", [False, True])
@pytest.mark.parametrize(
    "rules,wanted",
    [
        (("--max-row-drop", "5", "--max-rows", "5"), "The read stopped before the end"),
        (
            ("--max-distinct-drop", "id=10", "--unique-count-exact-limit", "id=3"),
            "max_distinct_drop on id",
        ),
        (("--forbid-new-values", "id", "--value-counts-limit", "id=2"), "forbid_new_values on id"),
    ],
)
def test_a_report_that_cannot_be_a_baseline_is_not_promoted(
    check, tmp_path: Path, rules: tuple[str, ...], wanted: str, several: bool
):
    """Each of these passed a first run and left every later run inconclusive."""
    source = _write(tmp_path / "drop" / "orders.csv", 2_000)
    target = tmp_path / ("baselines" if several else "accepted.json")
    result = check(source, *_checkpoint(target), "--scope", "full_source", *rules)
    assert result.code == 3, result
    message = (
        result.document["promotion"]["message"] if several else result.document["error"]["message"]
    )
    assert wanted in message
    assert not target.exists()


def test_a_capped_read_is_promoted_under_the_observed_scope(check, tmp_path: Path):
    source = _write(tmp_path / "drop" / "orders.csv", 2_000)
    accepted = tmp_path / "accepted.json"
    rules = ("--max-row-drop", "5", "--max-rows", "5", "--scope", "observed")
    for _ in range(2):
        result = check(source, *_checkpoint(accepted), *rules)
        assert result.code == 0, result
    assert accepted.exists()


@pytest.mark.parametrize(
    "case,wanted",
    [
        ("same directory", "must be separate from the source"),
        ("inside a recursive source", "must be separate from the source"),
        ("shared name", "would share the baseline orders.csv.json"),
        ("given twice", "is given more than once"),
        ("nested directories", "must be the same directory or separate ones"),
        ("mixed kinds", "must both be .json files or both directories"),
        ("report", "--report cannot be combined with a directory of baselines"),
        ("mistyped file", "must end in .json"),
    ],
)
def test_ambiguous_layouts_are_argument_errors(check, layout, case: str, wanted: str):
    drop, baselines = layout
    orders = drop / "orders.csv"
    other = _write(drop.parent / "other" / "orders.csv", 3)
    args: dict[str, tuple[str | Path, ...]] = {
        "same directory": (drop, *_checkpoint(drop)),
        "inside a recursive source": (drop, "-r", *_checkpoint(drop / "baselines")),
        "shared name": (orders, other, *_checkpoint(baselines)),
        "given twice": (orders, orders, *_checkpoint(baselines)),
        "nested directories": (
            *(drop, "--baseline", baselines, "--allow-missing-baseline"),
            *("--promote", baselines / "next"),
        ),
        "mixed kinds": (
            *(orders, "--baseline", baselines / "a.json", "--allow-missing-baseline"),
            *("--promote", baselines),
        ),
        "report": (orders, *_checkpoint(baselines), "--report", drop.parent / "r.json"),
        "mistyped file": (orders, "--min-rows", "1", "--promote", drop.parent / "accepted.jsn"),
    }
    before = _saved(drop.parent)
    result = check(*args[case])
    assert result.code == 3
    assert result.document["error"]["kind"] == "argument"
    assert wanted in result.document["error"]["message"]
    assert _saved(drop.parent) == before


def test_the_module_runs_the_cycle_as_a_process(layout):
    drop, baselines = layout
    command = [sys.executable, "-m", "dataprof.check", str(drop)]
    command += [str(arg) for arg in _checkpoint(baselines)]
    first = subprocess.run(command, capture_output=True, text=True, timeout=60, check=False)
    assert first.returncode == 0, first.stderr
    assert "promotion: saved" in first.stderr
    (drop / "orders.csv").unlink()
    second = subprocess.run(command, capture_output=True, text=True, timeout=60, check=False)
    assert second.returncode == 2, second.stderr
    assert "1 missing" in second.stderr


def test_unchanged_days_add_up_across_promotions_of_a_directory(check, layout):
    drop, baselines = layout
    rules = (*_checkpoint(baselines), "--max-unchanged-days", "2", "--reference-date")
    codes = [check(drop, *rules, f"2026-07-0{day}").code for day in (1, 2, 3)]
    assert codes == [0, 0, 0]
    assert check(drop, *rules, "2026-07-04").code == 1


def test_promotion_does_not_overwrite_the_policy_file(check, layout):
    drop, baselines = layout
    baselines.mkdir()
    policy = baselines / "orders.csv.json"
    policy.write_text('{"min_rows": 1}', encoding="utf-8")
    result = check(drop, "--policy", policy, "--promote", baselines)
    assert result.code == 3
    assert "--promote would overwrite" in result.document["error"]["message"]
    assert policy.read_text(encoding="utf-8") == '{"min_rows": 1}'


@pytest.mark.parametrize("flag", ["--promote", "--report", "--write-policy"])
@pytest.mark.parametrize(
    "route",
    [
        "absolute",
        "relative",
        "case",
        "source link",
        "parent link",
        "file link",
        "outward link",
        "unreadable output",
    ],
)
def test_dataset_output_is_refused_before_profiling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys, flag: str, route: str
):
    parts = tmp_path / "parts"
    parts.mkdir()
    fixture = Path(__file__).resolve().parents[2] / "examples" / "test_data" / "simple.parquet"
    shutil.copyfile(fixture, parts / "part.parquet")
    baseline = tmp_path / "baseline.json"
    dp.profile_file(parts).save(baseline)
    source: str | Path = parts
    target = parts / "saved.json"
    output = target
    if route == "relative":
        monkeypatch.chdir(tmp_path)
        source = "parts/"
        output = Path("parts/../parts/saved.json")
    elif route == "case":
        output = tmp_path / "PARTS" / target.name
        if not output.parent.is_dir():
            pytest.skip("needs a case-insensitive directory")
    elif route == "source link":
        source = tmp_path / "link"
        _link_directory(source, parts)
    elif route == "parent link":
        link = tmp_path / "link"
        _link_directory(link, parts)
        output = link / target.name
    elif route in {"file link", "outward link"}:
        outside = tmp_path / "outside.json"
        link, destination = (outside, target) if route == "file link" else (target, outside)
        try:
            link.symlink_to(destination)
        except OSError:
            pytest.skip("symlink creation unavailable")
        output = link
    elif route == "unreadable output":
        stat_if_present = entrypoint._stat_if_present  # ty: ignore[missing-attribute]

        def stat_destination(path: Path):
            if path == target:
                raise PermissionError(13, "Permission denied", str(path))
            return stat_if_present(path)

        monkeypatch.setattr(entrypoint, "_stat_if_present", stat_destination)

    def unexpected_profile(*args, **kwargs):
        pytest.fail("the check started profiling before validating its output")

    monkeypatch.setattr(entrypoint, "_profile_for_policy", unexpected_profile)
    args = [str(source), "--one-dataset", "--baseline", str(baseline), flag, str(output)]
    for mode in (["--json"], []):
        with pytest.raises(SystemExit) as exc:
            entrypoint.main([*args, *mode])
        assert exc.value.code == 3
        out, err = capsys.readouterr()
        expected = f"{flag} must be outside the --one-dataset directory"
        if mode:
            assert err == ""
            error = json.loads(out)["error"]
            assert error["kind"] == "argument"
            assert expected in error["message"]
        else:
            assert out == ""
            assert expected in err
        assert not output.exists()
        assert not target.exists()
        if route in {"file link", "outward link"}:
            assert output.is_symlink()


def test_empty_directories_leave_the_other_sources_checked(check, tmp_path: Path):
    good = _write(tmp_path / "good.csv", 2)
    empty = [tmp_path / name for name in ("empty1", "empty2")]
    for directory in empty:
        directory.mkdir()
    baselines = tmp_path / "baselines"
    args = (good, *empty, "--min-rows", "1")
    plain = check(*args)
    promoted = check(*args, "--promote", baselines)
    assert plain.code == promoted.code == 3
    assert promoted.document.pop("promotion")["status"] == "withheld"
    assert promoted.document == plain.document
    assert promoted.document["verdict"] == "error"
    good_doc, *empty_docs = promoted.document["sources"]
    assert good_doc["result"]["verdict"] == "pass"
    for entry, directory in zip(empty_docs, empty, strict=True):
        assert entry["path"] == str(directory)
        assert entry["error"]["kind"] == "input"
        assert "no supported files" in entry["error"]["message"]
    assert "1 passed, 0 failed, 0 inconclusive, 2 errors" in promoted.stderr
    assert not baselines.exists()


@pytest.mark.parametrize("use_baseline", [False, True])
def test_unreadable_directories_do_not_claim_checkpoint_names(
    check, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, use_baseline: bool
):
    drop = tmp_path / "drop"
    good = _write(drop / "orders.csv", 2)
    nested = _write(drop / "locked.json" / "nested.csv", 2)
    # One error would reserve a report that collides with a valid report's
    # directory. The other would need a directory named like a valid report.
    unreadable = {drop / "locked", drop / "orders.csv.json" / "blocked"}
    for directory in unreadable:
        directory.mkdir(parents=True)
    baselines = tmp_path / "baselines"
    baselines.mkdir()
    baseline = baselines / "locked.json"
    dp.profile_file(good).save(baseline)
    before = _saved(baselines)
    iterdir = Path.iterdir

    def list_directory(path: Path):
        if path in unreadable:
            raise PermissionError(13, "Permission denied", str(path))
        return iterdir(path)

    monkeypatch.setattr(Path, "iterdir", list_directory)
    args = [drop, "--recursive", "--min-rows", "1", "--promote", baselines]
    if use_baseline:
        # Use a separate promotion directory so a real baseline file named
        # locked.json doesn't get in the way of the valid nested output.
        args = [
            drop,
            "--recursive",
            "--min-rows",
            "1",
            "--baseline",
            baselines,
            "--allow-missing-baseline",
            "--promote",
            tmp_path / "next",
        ]
    result = check(*args)
    assert result.code == 3
    assert result.document["verdict"] == "error"
    assert result.document["promotion"]["status"] == "withheld"
    sources = {Path(entry["path"]): entry for entry in result.document["sources"]}
    for directory in unreadable:
        assert sources[directory]["error"]["kind"] == "input"
        assert "Permission denied" in sources[directory]["error"]["message"]
    for path in (good, nested):
        assert sources[path]["result"]["verdict"] == "pass"
    if use_baseline:
        # "locked" is in the run with an error, so its baseline lacks no source.
        assert result.document["missing"] == []
    assert "2 passed, 0 failed, 0 inconclusive, 2 errors" in result.stderr
    assert _saved(baselines) == before
    assert not (tmp_path / "next").exists()


@pytest.mark.parametrize("error", [FileNotFoundError, NotADirectoryError])
def test_a_baseline_path_through_a_file_is_an_absent_baseline(
    check, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: type[OSError]
):
    nested = _write(tmp_path / "drop" / "orders.json" / "nested.csv", 2)
    baselines = tmp_path / "baselines"
    baselines.mkdir()
    dp.profile_file(nested).save(baselines / "orders.json")

    # Windows raises the first error for such a path, other systems the second.
    load_report = dp.ProfileReport.load

    def load(path: Path):
        if path.name == "nested.csv.json":
            raise error(2, "no such baseline", str(path))
        return load_report(path)

    monkeypatch.setattr(dp.ProfileReport, "load", load)
    args = (tmp_path / "drop", "--recursive", "--min-rows", "1", "--baseline", baselines)
    (refused,) = check(*args).document["sources"]
    assert "--allow-missing-baseline accepts" in refused["error"]["message"]
    (accepted,) = check(*args, "--allow-missing-baseline").document["sources"]
    assert accepted["result"]["verdict"] == "pass"


@pytest.mark.parametrize("flag", ["--baseline", "--promote"])
@pytest.mark.parametrize("name", ["baselines.v1", "baselines.json"])
@pytest.mark.parametrize("exists", [False, True])
def test_dotted_checkpoint_directory_must_exist(check, layout, flag: str, name: str, exists: bool):
    drop, baselines = layout
    directory = baselines.with_name(name)
    args = (drop, "--min-rows", "1", flag, directory)
    if not exists:
        result = check(*args)
        assert result.code == 3
        error = result.document["error"]
        assert error["kind"] == "argument"
        assert flag in error["message"]
        assert "Create a new directory with a dot in its name first" in error["message"]
        assert not directory.exists()
        return

    directory.mkdir()
    if flag == "--baseline":
        for source in drop.iterdir():
            dp.profile_file(source).save(directory / f"{source.name}.json")
    second = check(*args)
    assert second.code == 0, second
    if flag == "--baseline":
        assert all(
            Path(entry["baseline"]).parent == directory for entry in second.document["sources"]
        )
    else:
        assert second.document["promotion"]["status"] == "saved"
        assert sorted(_saved(directory)) == ["customers.csv.json", "orders.csv.json"]


def test_case_variant_baseline_with_unknown_id_is_missing(
    check, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    source = _write(tmp_path / "orders.csv", 2)
    baselines = tmp_path / "baselines"
    baselines.mkdir()
    other = baselines / "Orders.csv.json"
    dp.profile_file(source).save(other)
    monkeypatch.setattr(entrypoint, "_identity", lambda path: None)
    result = check(source, "--baseline", baselines, "--allow-missing-baseline", "--min-rows", "1")
    assert result.code == 2, result
    assert result.document["sources"][0]["result"]["verdict"] == "pass"
    assert result.document["missing"] == [{"name": "Orders.csv", "baseline": str(other)}]


def test_broken_case_variant_baseline_link_is_missing(check, tmp_path: Path):
    source = _write(tmp_path / "orders.csv", 2)
    baselines = tmp_path / "baselines"
    baselines.mkdir()
    other = baselines / "Orders.csv.json"
    try:
        other.symlink_to(tmp_path / "absent.json")
    except OSError:
        pytest.skip("symlink creation unavailable")
    result = check(source, "--baseline", baselines, "--allow-missing-baseline", "--min-rows", "1")
    assert result.document["missing"] == [{"name": "Orders.csv", "baseline": str(other)}]
