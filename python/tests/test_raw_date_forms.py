"""The date parser fast paths keep every raw date count. Rust twin: tests/it/raw_date_forms.rs."""

import json
from pathlib import Path

from _profile_routes import _routes


def test_every_accepted_date_form_keeps_its_count_on_every_route(tmp_path):
    forms = json.loads(
        (Path(__file__).parents[2] / "tests/fixtures/raw_date_forms.json").read_text(
            encoding="utf-8"
        )
    )
    wrong = []
    for valid in forms["valid"]:
        for component in ("invalid_dates", "type_mismatch"):
            for invalid in forms[component]:
                for route, run in _routes(tmp_path).items():
                    report = run("dates", [valid] * 20 + [invalid])
                    contribs = (
                        (report.to_dict().get("quality") or {}).get("consistency") or {}
                    ).get("contributions") or []
                    failing = [(c["component"], c["failing"]) for c in contribs if c["failing"]]
                    if failing != [(component, 1)]:
                        wrong.append(
                            f"[{route}] {valid!r}/{invalid!r}: {failing}, expected {component}"
                        )
    assert not wrong, "\n".join(wrong)
