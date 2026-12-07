# dataprof 0.15.1 · No going back

<!-- release-body:start -->

A published series is rarely current on the day you fetch it. A weekly price file arrives with a few days of lag, a quarterly series is refreshed monthly, an annual one every month. `max_date_age` compares the newest date with today against a fixed number of days, so a limit taken from the refresh cadence fails such a source on every normal update, and a limit wide enough to pass it misses a feed that stopped moving. When we replayed the commit histories of seven bot-maintained public datasets, nearly all the false alarms of the policies we wrote came from that one rule.

This patch adds the rule the replay asked for. `forbid_date_regression` reads the baseline: a date column's newest date may stay where it was or move on, and it fails when it moves back. Paired with a `max_date_age` sized to the source's normal lag plus its refresh cadence, the age limit catches a feed that froze and the new rule catches a newest date that slipped back inside that window, as when a republished file comes from an older extract. On the replay that shaped it, the pair caught all 7 freshness incidents with 3 false alarms, against 188 for an age limit set from the cadence alone. That replay is also where the rule was tuned, so read those numbers as a best case.

Nothing is removed, and no report number moves: the whole-report diff against 0.15.0 over the 222-file test corpus differs only in the build's commit id.

```python
baseline = dataprof.ProfileReport.load("baselines/prices.json")  # newest published_at: 2026-12-07
report = dataprof.profile("prices.csv")                          # newest published_at: 2021-12-02
result = report.check(baseline=baseline, forbid_date_regression=["published_at"])
result.verdict  # 'fail'
```

## What changed

- **A newest date that must not move back** (#1523). `report.check(baseline=..., forbid_date_regression=["published_at"])`, the policy key `forbid_date_regression`, and `--forbid-date-regression COLUMN` in `python -m dataprof.check`. The check carries both newest dates as `YYYY-MM-DD` and the change in days. On a partial read it decides only what the rows it read can prove: a pass needs the whole baseline, a fail needs the whole current source, and otherwise it is `evidence_incomplete`. A column read as text is not evaluated, and a 0.15.0 report works as the baseline without re-profiling. The gate-result schema stays at version 1, with the new check code and a date value added.
- **An unclosed quote on the direct CSV route** (#1522). `analyze_csv_file` now records a source that ends inside a quoted field as the engines do, and withholds the column fingerprints, which would otherwise describe rows the quote swallowed. With `flexible: false` it refuses such a source. The quote tracker the engines share now treats a CR or LF configured as the quote byte the way the `csv` crate does.
- **Smaller extras.** The `jupyter` and `all` extras no longer install IPython, which nothing imported (#1512). The gate examples print `check.message`, since `reason` is empty on a violation (#1515).

## In the Action

[dataprof-action](https://github.com/AndreaBozzo/dataprof-action) v2.2 installs the newest 0.15 patch by default and reports the version it installed as the `dataprof-version` output. A policy with `"forbid_date_regression"` works through its `policy` input with no Action change.

@tondad80-dev removed the IPython extra (#1512). Thank you.

## Install

```bash
# Python
pip install --upgrade dataprof==0.15.1

# Rust
cargo add dataprof@0.15.1
```

Wheels cover standard CPython 3.11 to 3.15 on Linux, macOS and Windows; Rust 1.96 remains the minimum supported version. The locked build carries `serde_json` 1.0.157, past RUSTSEC-2026-0649 and RUSTSEC-2026-0650 (#1521); Rust projects pick it up with `cargo update -p serde_json`.

## Known limitations

The 0.15.0 list still applies. Two more, for this rule:

- **A flat `to_dict()` summary carries no date statistics** (#1526), so as a baseline it leaves `forbid_date_regression` not evaluated. Save baselines with `save()` or `to_json()`.
- **The age of each date column is shown only once a rule names it**, which makes sizing the lag-aware `max_date_age` a two-step job; deriving a starting policy from the baseline is planned (#1528).

<!-- release-body:end -->

The full list of changes is in the [changelog](CHANGELOG.md).
