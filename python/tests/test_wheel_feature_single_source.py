"""The shipped wheel feature set lives in exactly one place.

`pip install dataprof` gets a wheel the release builds in
`.github/workflows/python-dist.yml`, while `pip install --no-binary dataprof`
builds the sdist through the PEP 517 backend (maturin reading `pyproject.toml`).
If the feature list is declared in both places and they drift, the two install
paths silently diverge in capability. The rule: `[tool.maturin] features` in `pyproject.toml` is the
single declaration, and neither the wheel nor the sdist step in the release
build passes `--features` (maturin falls back to the pyproject config when
the CLI flag is absent).
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]


def _release_build_workflow() -> str:
    """The workflow holding the release's maturin steps, called by release.yml."""
    return (REPO_ROOT / ".github/workflows/python-dist.yml").read_text(encoding="utf-8")


def _pyproject() -> dict[str, Any]:
    return tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))


def _tool_maturin_features() -> list[str]:
    """The `features` list from `[tool.maturin]`."""
    maturin = _pyproject().get("tool", {}).get("maturin")
    assert maturin is not None, "pyproject.toml has no [tool.maturin] section"
    assert "features" in maturin, "[tool.maturin] declares no features list"
    return maturin["features"]


def test_pyproject_declares_a_nonempty_wheel_feature_set():
    assert _tool_maturin_features(), "the shipped feature set must be declared in pyproject.toml"


def _optional_dependency_extras() -> dict[str, list[str]]:
    """Every entry under `[project.optional-dependencies]`."""
    extras = _pyproject()["project"].get("optional-dependencies")
    assert extras is not None, "pyproject.toml has no [project.optional-dependencies] section"
    return extras


def test_no_extra_resolves_to_nothing():
    """An extra may only exist if installing it installs something.

    `database = []` shipped for several releases as a placeholder for a
    compile-time feature (#588). `pip install dataprof[database]` succeeded and
    produced a package with no database support, which is a worse answer than
    no extra at all. Compile-time features belong in build instructions.
    """
    extras = _optional_dependency_extras()
    assert extras, "expected at least one optional-dependency extra"
    empty = sorted(name for name, requirements in extras.items() if not requirements)
    assert not empty, (
        f"extras resolve to no requirements: {empty}. An extra that installs nothing "
        "promises an install path that does not exist; document the build instead."
    )


def _maturin_args_lines(workflow: str) -> list[str]:
    """The `args:` values of every maturin-action step (wheels + sdist).

    Scoped by step rather than by "has the word maturin appeared yet": the
    workflow also runs git-cliff with an ``args:`` of its own, and any action
    added later would be swept in by a file-position test.
    """
    args = []
    in_maturin_step = False
    for line in workflow.splitlines():
        stripped = line.strip()
        if stripped.startswith("- "):
            # A new step begins; its first key may sit on the dash line.
            in_maturin_step = False
            stripped = stripped[2:]
        if stripped.startswith("uses:"):
            in_maturin_step = "maturin-action" in stripped
        elif in_maturin_step and stripped.startswith("args:"):
            args.append(stripped)
    return args


def test_release_workflow_does_not_duplicate_the_feature_flag():
    """Neither the wheel nor the sdist maturin step may pass `--features`:
    maturin reads `[tool.maturin] features` from pyproject.toml when the CLI
    flag is absent, so a second declaration here is how the two install paths
    drift. (Cargo `cargo check/test --features` lines in the same file are CI
    matrix checks, not packaging, and are not governed by this rule.)"""
    args = _maturin_args_lines(_release_build_workflow())
    assert args, "expected at least one maturin build/sdist step in the release build"
    for line in args:
        assert "--features" not in line, (
            f"maturin step must not pass --features ({line!r}); the shipped set is "
            "declared once, in [tool.maturin] features in pyproject.toml"
        )


# --- the smoke test must keep pace with what we ship (#590) -----------------

WHEEL_SMOKE = REPO_ROOT / ".github/scripts/wheel_smoke.py"

# What each shipped feature is supposed to turn on in `dataprof.capabilities()`.
# Derived from `crates/dataprof-python/src/lib.rs`, where the flags are set from
# `cfg!`, and `python/dataprof/_capabilities.py`, which maps them to the public
# names. A feature that is only a prerequisite turns nothing on by itself.
SHIPPED_FEATURE_CAPABILITIES: dict[str, tuple[str, ...]] = {
    "python": (),
    "python-async": (),
    "async-streaming": ("async_streaming", "url_profiling"),
    "parquet-async": ("remote_parquet",),
}


def test_every_shipped_feature_has_a_declared_capability_meaning():
    """Adding a feature to the wheel must not be possible without saying what it
    turns on.

    This is the drift that would otherwise be silent: the shipped set grows, the
    wheel smoke test keeps passing because it never learned to check the new
    surface, and a wheel missing that surface ships green.
    """
    declared = set(_tool_maturin_features())
    mapped = set(SHIPPED_FEATURE_CAPABILITIES)
    assert declared == mapped, (
        f"[tool.maturin] features and SHIPPED_FEATURE_CAPABILITIES disagree: "
        f"only in pyproject={sorted(declared - mapped)}, "
        f"only here={sorted(mapped - declared)}. Update this map and add the "
        f"matching assertion to {WHEEL_SMOKE.name}."
    )


def test_wheel_smoke_asserts_every_shipped_capability():
    """Every capability the shipped features turn on is asserted against the
    installed wheel.

    `capabilities()` reads compile-time `cfg!` flags, so only a check running on
    the built artifact can catch a feature that failed to compile in.
    """
    smoke = WHEEL_SMOKE.read_text(encoding="utf-8")
    expected = sorted({name for names in SHIPPED_FEATURE_CAPABILITIES.values() for name in names})
    assert expected, "the shipped feature set turns on no capability at all"
    missing = [name for name in expected if f"caps.{name}" not in smoke]
    assert not missing, (
        f"{WHEEL_SMOKE.name} never asserts {missing} against the installed wheel; "
        "a wheel built without those features would pass the smoke job."
    )


CI_WORKFLOW = REPO_ROOT / ".github/workflows/ci.yml"

# The CI jobs that must exercise the configuration users actually receive, and
# so must never pass `--features`. Jobs deliberately building a different set
# (the async-URL matrix, the database legs) are not listed and are free to.
SHIPPED_SET_JOBS = ("python-tests", "examples-smoke")


def _job_body(workflow: str, job: str) -> str:
    """The lines of one top-level job, up to the next job key."""
    lines = workflow.splitlines()
    start = next(
        (i for i, line in enumerate(lines) if line == f"  {job}:"),
        None,
    )
    assert start is not None, f"{CI_WORKFLOW.name} has no job named {job!r}"
    body = []
    for line in lines[start + 1 :]:
        if re.match(r"^  \S", line):  # the next top-level job key
            break
        body.append(line)
    return "\n".join(body)


def test_shipped_set_jobs_build_without_a_feature_flag():
    """The jobs that run the suite must build exactly what ships.

    `maturin develop` with no `--features` falls back to `[tool.maturin]
    features`, so these jobs track the shipped set automatically. Passing the
    flag here would pin them to a set of their own, and the configuration users
    receive would go untested by any job — every one of them building either
    more or less than it (#590).
    """
    workflow = CI_WORKFLOW.read_text(encoding="utf-8")
    for job in SHIPPED_SET_JOBS:
        body = _job_body(workflow, job)
        develop = [line.strip() for line in body.splitlines() if "maturin develop" in line]
        assert develop, f"job {job!r} no longer builds the extension with maturin develop"
        for line in develop:
            assert "--features" not in line, (
                f"job {job!r} pins its own feature set ({line!r}); it must build the "
                "shipped set declared in [tool.maturin] features"
            )
