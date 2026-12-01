"""Run the query-result guide's engine-independent baseline example."""

from pathlib import Path

import pytest


def test_query_result_guide_baseline(capsys: pytest.CaptureFixture[str]):
    pytest.importorskip("pyarrow")
    guide = Path(__file__).resolve().parents[2] / "docs/guides/query-results.md"
    _, heading, section = guide.read_text(encoding="utf-8").partition(
        "## Check against a baseline\n"
    )
    _, fence, block = section.partition("```python\n")
    snippet, closing_fence, _ = block.partition("\n```")
    assert heading and fence and closing_fence, "Missing baseline example"
    exec(compile(snippet, str(guide), "exec"), {})
    assert capsys.readouterr().out.splitlines() == [
        "fail",
        "max_row_count_drop",
        "max_null_count_increase",
    ]
