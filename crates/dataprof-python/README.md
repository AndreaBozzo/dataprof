# dataprof-python

PyO3 extension for the `dataprof` Python package. Install `dataprof` with
pip to run the example on a local CSV. Rust callers use the
[`dataprof` facade](https://docs.rs/dataprof).

```python
import dataprof as dp

report = dp.profile("orders.csv")
print(report.rows)
```

[Python guide](https://github.com/AndreaBozzo/dataprof/blob/HEAD/docs/python/README.md)
