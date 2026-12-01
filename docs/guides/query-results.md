# Profile a query result

Run the query in your engine, export its result as Arrow, and pass the Arrow
table or record batch reader to `dataprof.profile()`. Save a report from an
accepted run and use it as the baseline for later runs.

## PySpark

Use `DataFrame.toArrow()` with PySpark 4.0 or later and `pyarrow`. With Java
configured for PySpark, this example starts a local Spark session and sets its
SQL session time zone to UTC.
Pass `df.toArrow()` to `dp.profile()`. `df.collect()` returns `Row` objects.

```python
import dataprof as dp
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
try:
    result = spark.sql("""
        SELECT id AS order_id,
               CAST(id AS DECIMAL(12, 2)) AS amount,
               TIMESTAMP '2026-01-01 12:00:00' AS ordered_at
        FROM range(100)
        WHERE id < 10
    """)
    report = dp.profile(result.toArrow(), name="orders")
    print(report.rows)
finally:
    spark.stop()
```

Prefer `toArrow()` over `toPandas()`. The pandas conversion drops the timestamp
time zone and represents decimals as `object`. With a non-UTC Spark session
time zone, pandas receives session-local wall-clock times while Arrow retains
UTC instants.

## DuckDB

Install `duckdb` and `pyarrow`. Keep the connection open while dataprof consumes
the record batch reader.

```python
import dataprof as dp
import duckdb

with duckdb.connect() as conn:
    result = conn.sql("SELECT i AS order_id FROM range(100) AS orders(i) WHERE i < 10")
    report = dp.profile(result.arrow(), name="orders")
    print(report.rows)
```

The relation also exposes the reader through `.to_arrow_reader()` in recent
DuckDB versions. Older code may use `.fetch_record_batch()`. Run the query again
to get a fresh reader for another profile.

## ADBC

Execute the query through an ADBC driver and pass the reader from
`fetch_record_batch()` to `dp.profile()` while the cursor is open. See the
[PostgreSQL ADBC example](database-connectors.md#python) and the
[ADBC notes in the Python guide](../python/README.md#database-query-results-through-adbc).

## Check against a baseline

Use the same query, Arrow route, time zone and profiling options for the
baseline and current run. The two Arrow tables below stand in for the results
from those runs. The check allows a row count drop of up to 10% and no new
nulls in `amount`.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import dataprof as dp
import pyarrow as pa

accepted = pa.table({"order_id": [1, 2, 3, 4], "amount": [12, 15, 20, 25]})
current = pa.table({"order_id": [1, 2, 3], "amount": [12, None, 20]})

with TemporaryDirectory() as directory:
    baseline_path = Path(directory) / "baseline.json"
    dp.profile(accepted, name="orders").save(baseline_path)
    baseline = dp.ProfileReport.load(baseline_path)

report = dp.profile(current, name="orders")
gate = report.check(
    baseline=baseline,
    max_row_count_drop=10,
    max_null_count_increase={"amount": 0},
)
print(gate.verdict)
for violation in gate.violations:
    print(violation.code)
```

In a pipeline, keep the baseline report between runs and use the verdict to
decide whether the current result can proceed.

## Bound the result and query the table snapshot

- Filter or limit in the query before exporting. A table export collects the
  whole result in one Python process. A record batch reader lets dataprof
  consume one batch at a time in that process.
- Use UTC for timestamp exports. Set the session to UTC if your engine
  interprets timestamps in a session time zone.
- Query Delta or Iceberg tables through an engine that understands the table
  format. The files under a table can include deleted rows and superseded
  files. The engine applies the snapshot's rules before exporting Arrow.
- For a plain directory of output parts, profile one part file or run
  `python -m dataprof.check DIR` with a gate rule such as `--min-rows 1` to
  check each supported file separately. To profile the whole query result
  as one source, export it through Arrow.
