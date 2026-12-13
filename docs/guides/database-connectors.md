# Profiling a database table

`dataprof` has no built-in database drivers. Export the query result as an
Arrow stream or table and pass it to `dp.profile()` directly; the driver owns
the connection, credentials, and transaction.

## ADBC

Use an [ADBC](https://arrow.apache.org/adbc/) driver such as
`adbc-driver-postgresql` (with `pyarrow` installed) and pass the
`RecordBatchReader` returned by `fetch_record_batch()` so batches stream with
bounded memory:

```python
import adbc_driver_postgresql.dbapi as pg  # pip install adbc-driver-postgresql pyarrow
import dataprof as dp

with pg.connect("postgresql://user:pass@localhost/mydb") as conn, conn.cursor() as cur:
    cur.execute("SELECT id, amount, created_at FROM orders")
    report = dp.profile(cur.fetch_record_batch(), name="postgres:orders")

result = report.check(max_null_percentage={"amount": 5.0})
```

ConnectorX (`cx.read_sql(..., return_type="arrow")`) or any driver exposing
`__arrow_c_stream__` / `__arrow_c_array__` works the same way.

## DuckDB

Install `duckdb` and `pyarrow`, and pass the relation's `.arrow()` reader while
the connection stays open:

```python
import dataprof as dp
import duckdb

with duckdb.connect() as conn:
    relation = conn.sql("SELECT i AS id, i * 1.5 AS amount FROM range(100) t(i)")
    report = dp.profile(relation.arrow(), name="duckdb:orders")
    print(f"{report.rows} rows, score={report.quality_score}")
```

Pass the reader (`fetch_record_batch()` or `.arrow()`) rather than materializing
a full Arrow table when profiling large tables.
