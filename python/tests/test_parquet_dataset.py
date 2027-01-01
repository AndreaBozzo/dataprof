"""A flat Parquet release shares one scan, sample and source identity."""

import hashlib
import json
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import dataprof as dp
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dataprof.check import __main__ as cli


def table(ids):
    return pa.table(
        {
            "id": pa.array(ids, type=pa.int64()),
            "category": pa.array([str(i % 2) for i in ids], type=pa.string()).dictionary_encode(),
            "nested": pa.array(
                [{"items": [i, None]} for i in ids],
                type=pa.struct([("items", pa.list_(pa.int64()))]),
            ),
            "amount": pa.array([Decimal(i) / 10 for i in ids], type=pa.decimal128(8, 2)),
            "day": pa.array([date(2026, 1, i + 1) for i in ids], type=pa.date32()),
            "missing": pa.nulls(len(ids)),
            "blob": pa.array([bytes([i, 255]) for i in ids], type=pa.binary()),
        }
    )


def dataset(root, groups):
    directory = root / "parts"
    directory.mkdir()
    tables = [table(ids) for ids in groups]
    for i, t in enumerate(tables):
        pq.write_table(t, directory / f"part-{10 if i == 0 else i + 1}.parquet", row_group_size=2)
    single = root / "single.parquet"
    pq.write_table(pa.concat_tables(tables), single)
    return directory, single


def metrics(report):
    docs = [report.to_dict(), json.loads(report.to_json())]
    for doc in docs:
        for key in ("id", "timestamp", "source", "data_source", "execution", "source_identity"):
            doc.pop(key, None)
    return docs


@pytest.mark.parametrize(
    "groups", [([1],), ([], []), ([], [1, 2]), ([1], [], [2]), ([1], []), ([1, 2, 3], [3, 4, 5])]
)
def test_directory_parity(tmp_path, groups):
    directory, single = dataset(tmp_path, groups)
    for name in ("_SUCCESS", "_metadata", ".crc", "_skip.parquet"):
        (directory / name).write_bytes(b"ignored")
    options: dict[str, Any] = dict(unique_keys=[["id", "category"]], threads=2)
    report = dp.profile(directory, **options)
    assert metrics(report) == metrics(dp.profile_file(single, **options))
    if report.rows == 6:
        assert report.to_dict()["quality"]["uniqueness"]["duplicate_rows"] == 1
        assert report.to_dict()["composite_keys"][0]["repeated_rows"] == 1


def test_part_list(tmp_path):
    directory, single = dataset(tmp_path, ([1, 2, 3], [4, 5, 6]))
    # The annotations let ty check that a list of one path type is accepted.
    paths: list[Path] = sorted(directory.iterdir(), reverse=True)
    names: list[str] = [str(p) for p in paths]
    for report in (dp.profile_file(paths), dp.profile_file(names), dp.profile(names)):
        assert metrics(report) == metrics(dp.profile(single))
        assert report.source_identity == dp.profile(directory).source_identity
    with pytest.raises(ValueError, match="no .parquet parts"):
        dp.profile_file([])


def test_manifest(tmp_path):
    directory, _ = dataset(tmp_path, ([1], [2]))
    paths = sorted(directory.iterdir())
    digest = hashlib.sha256()
    for path in paths:
        name = path.name.encode()
        digest.update(
            len(name).to_bytes(8, "little") + name + path.stat().st_size.to_bytes(8, "little")
        )
    report = dp.profile(directory, source_version="v1")
    assert report.source_identity == dict(
        version="v1",
        part_count=2,
        parts_size_bytes=sum(p.stat().st_size for p in paths),
        parts_sha256=digest.hexdigest(),
    )
    assert json.loads(report.to_json())["data_source"]["size_bytes"] == sum(
        p.stat().st_size for p in paths
    )
    paths[1].rename(directory / "part-20.parquet")
    identity = dp.profile(directory).source_identity
    assert identity is not None
    assert identity["parts_sha256"] != digest.hexdigest()
    with pytest.raises(ValueError, match="content_digest"):
        dp.profile(directory, content_digest=True)


@pytest.mark.parametrize(
    "options",
    [
        dict(max_rows=5),
        dict(max_rows=1),
        dict(max_rows=2),
        dict(max_rows=9),
        dict(stop_condition=dp.StopCondition.max_rows(4)),
        dict(columns=["nested", "id"], threads=3),
        dict(metrics=["statistics"]),
    ],
)
def test_scan(tmp_path, options):
    directory, single = dataset(tmp_path, ([1, 2, 3], [4, 5, 6], [7, 8, 9]))
    report = dp.profile_file(directory, **options)
    reference = dp.profile_file(single, **options)
    assert metrics(report) == metrics(reference)
    for key in ("sampled_row_ranges", "sampling_ratio", "truncation_reason", "rows_processed"):
        assert report.to_dict()["execution"].get(key) == reference.to_dict()["execution"].get(key)


@pytest.mark.parametrize(
    "fields",
    [
        [("other", pa.int64()), ("b", pa.int64())],
        [("b", pa.int64()), ("a", pa.int64())],
        [("a", pa.string()), ("b", pa.int64())],
        [pa.field("a", pa.int64(), nullable=False), ("b", pa.int64())],
        [("a", pa.int64())],
    ],
)
def test_schema(tmp_path, fields):
    pq.write_table(pa.table({"a": [1, 2], "b": [1, 2]}), tmp_path / "1.parquet")
    pq.write_table(pa.schema(fields).empty_table(), tmp_path / "2.parquet")
    with pytest.raises(ValueError, match=r"2.parquet.*schema mismatch.*field.*[ab]"):
        dp.profile(tmp_path, columns=["a"], max_rows=1)


def test_nested_metadata_and_nullability(tmp_path):
    for i in range(3):
        child = pa.field("child", pa.int32(), nullable=i != 2, metadata={"v": str(i)})
        schema = pa.schema([("parent", pa.struct([child]))])
        pq.write_table(schema.empty_table(), tmp_path / f"{i}.parquet")
        if i == 1:
            assert dp.profile(tmp_path).rows == 0
    with pytest.raises(ValueError, match=r"2.parquet.*field 1.*parent"):
        dp.profile(tmp_path)


def test_metadata(tmp_path):
    for i in range(2):
        schema = pa.schema(
            [pa.field("a", pa.int64(), metadata={"field": str(i)})], metadata={"schema": str(i)}
        )
        pq.write_table(pa.table({"a": [i]}, schema=schema), tmp_path / f"{i}.parquet")
    assert dp.profile(tmp_path).rows == 2


@pytest.mark.parametrize("name", ["broken.parquet", "readme.txt", "year=2026"])
def test_bad_part(tmp_path, name):
    pq.write_table(table([1, 2]), tmp_path / "1.parquet")
    bad = tmp_path / name
    if name.startswith("year"):
        bad.mkdir()
    else:
        bad.write_bytes(b"bad")
    with pytest.raises(ValueError, match=name) as exc:
        dp.profile(tmp_path, max_rows=1)
    if bad.is_dir():
        assert "partition directories" in str(exc.value)


def test_cli_dataset(tmp_path, capsys):
    directory, _ = dataset(tmp_path, ([1, 2], [2, 3]))
    baseline = tmp_path / "baseline.json"
    output = tmp_path / "report.json"
    args = [str(directory), "--min-rows", "4", "--json"]
    assert cli.main(args) == 1
    capsys.readouterr()
    assert (
        cli.main([*args, "--one-dataset", "--report", str(output), "--promote", str(baseline)]) == 0
    )
    assert json.loads(output.read_text())["source_identity"]["part_count"] == 2
    verdict = json.loads(capsys.readouterr().out)
    assert verdict["source_identity"] == dp.ProfileReport.load(baseline).source_identity
    assert cli.main([*args, "--one-dataset", "--baseline", str(baseline)]) == 0
    capsys.readouterr()
    assert cli.main([*args, "--one-dataset", "--content-digest"]) == 3
    assert "--content-digest" in json.loads(capsys.readouterr().out)["error"]["message"]
    for sources in ([str(output)], [str(directory), str(output)], [str(directory), "--recursive"]):
        with pytest.raises(SystemExit):
            cli.main([*sources, "--one-dataset", "--min-rows", "1"])


def test_sample_with_empty_parts(tmp_path):
    directory, single = dataset(tmp_path, ([], [1, 2, 3], [], [4, 5, 6], []))
    assert metrics(dp.profile(directory, max_rows=4)) == metrics(dp.profile(single, max_rows=4))


def test_order_and_sampling(tmp_path):
    directory, _ = dataset(tmp_path, ([1, 2, 3], [4, 5, 6]))
    first = dp.profile(directory)
    sample = dp.profile(directory, max_rows=1)
    (directory / "part-10.parquet").rename(directory / "part-3.parquet")
    second = dp.profile(directory)
    for report in (first, second):
        assert report.rows == 6

    def stats(report):
        return next(c for c in report.to_dict()["columns"] if c["name"] == "id")["stats"]

    assert stats(first) == stats(second)
    assert stats(sample) != stats(dp.profile(directory, max_rows=1))


def test_repeated_path_unknown_column_and_extension_case(tmp_path):
    directory, single = dataset(tmp_path, ([1, 2], [3]))
    part = directory / "part-10.parquet"
    with pytest.raises(ValueError, match="listed twice"):
        dp.profile_file([part, part])
    other_spelling = directory / ".." / directory.name / part.name
    with pytest.raises(ValueError, match="listed twice"):
        dp.profile_file([part, other_spelling])
    errors = []
    for source in (directory, single):
        with pytest.raises(ValueError) as exc:
            dp.profile(source, columns=["nope"])
        errors.append((type(exc.value), str(exc.value)))
    assert errors[0] == errors[1]
    part.rename(directory / "part-10.PARQUET")
    assert dp.profile(directory).rows == 3


def test_an_option_the_schema_cannot_serve_blames_no_part(tmp_path):
    table = pa.table({"id": [1, 2], "nested": [[1], [2]]})
    directory = tmp_path / "parts"
    directory.mkdir()
    pq.write_table(table, directory / "part-0.parquet")
    pq.write_table(table, tmp_path / "one.parquet")
    requests: list[dict[str, Any]] = [{"group_by": "nested"}, {"value_counts": ["nested"]}]
    for options in requests:
        errors = []
        for source in (directory, tmp_path / "one.parquet"):
            with pytest.raises(ValueError) as exc:
                dp.profile(source, **options)
            errors.append((str(exc.value), exc.value.__cause__))
        assert errors[0] == errors[1]
        assert "part-0" not in errors[0][0]


def test_symlinks(tmp_path):
    directory, single = dataset(tmp_path, ([1],))
    link = tmp_path / "linked"
    try:
        link.symlink_to(directory, target_is_directory=True)
    except OSError:
        pytest.skip("symlink creation unavailable")
    assert dp.profile(link).rows == 1
    (directory / "alias.parquet").symlink_to(single)
    assert dp.profile(directory).rows == 2
    latest = directory / "latest.parquet"
    latest.symlink_to(directory / "part-10.parquet")
    with pytest.raises(ValueError, match="listed twice"):
        dp.profile(directory)
    latest.unlink()
    (directory / "nested").symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(ValueError, match="partition directories"):
        dp.profile(directory)


def test_stop_and_format_refusals(tmp_path):
    directory, _ = dataset(tmp_path, ([1],))
    for source in (directory, list(directory.iterdir())):
        with pytest.raises(ValueError, match="row-limit"):
            dp.profile_file(source, stop_condition=dp.StopCondition.max_bytes(1))
        with pytest.raises(ValueError, match="Parquet"):
            dp.profile_file(source, format="csv")
