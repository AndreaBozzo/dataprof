"""A valid boundary cannot replace a later UTF-8 error.

Rust twin: tests/it/encoding_sample_boundary.rs.
"""

from pathlib import Path

import dataprof as dp

# The \xff after 1 MiB less one byte of header and padding, the two-byte "é"
# that straddles the 1 MiB sample boundary and its newline.
TRUE_OFFSET = 1024 * 1024 + 2


def test_valid_utf8_at_the_sample_boundary_preserves_the_later_error(tmp_path: Path):
    path = tmp_path / "late-utf8.csv"
    prefix = b"value\n"
    path.write_bytes(prefix + b"a" * (1024 * 1024 - 1 - len(prefix)) + "é\n".encode() + b"\xff\n")
    wrong = []
    for engine in ("auto", "incremental", "columnar"):
        try:
            dp.profile(path, engine=engine)
        except Exception as error:
            message = str(error).lower()
            # An error that carries an encoding guess must name the true fault,
            # never the valid boundary sequence. The incremental engine's own
            # parse error carries no guess and stays allowed.
            if ("latin" in message or "windows-1252" in message) and (
                f"offset {TRUE_OFFSET}" not in message
            ):
                wrong.append(f"[{engine}] {error}")
        else:
            wrong.append(f"[{engine}] invalid UTF-8 accepted")
    assert not wrong, "\n".join(wrong)
