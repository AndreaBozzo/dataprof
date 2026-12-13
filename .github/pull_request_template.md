## What changed

<!-- Two or three sentences: what a user gets, or what stops going wrong.
     Keep the whole description short; several people read it. -->

<!-- If the change shows in the API, a short before/after example says it
     faster than prose. Delete it otherwise.

```python
dp.profile(...).to_dict()["columns"][0]["null_count"]
# before: 0   after: 1
```
-->

**Related issue:** Closes #

## Author

<!-- See "Contributions and AI tools" in docs/CONTRIBUTING.md. -->

- [ ] The issue is assigned to me, or a maintainer asked for this PR.
- [ ] I have read every line of this PR, can explain each change, and will answer the review myself.
- **AI tools used, and for what:** none / ...

## Acceptance criteria

<!-- One line per criterion of the issue: met in which file or test, or left
     out and why. Delete this section if the issue has none. -->

- [ ] ...

## Class of defect

<!-- For a fix: neighbouring values (extremes, zero, empty, null), input
     routes (sync/async, file/bytes, each engine, Python in-memory) and report
     forms (Rust document, flat summary) the same code serves. A few words
     each. Delete this section for a feature or docs change. -->

- Covered: ...
- Left out: ...

**Behaviour change:** <!-- one line: what moves in default reports, and what
a user re-baselines. Delete if nothing moves. -->

<details>
<summary>Verification</summary>

<!-- The commands you ran and what they reported. Run what matches what you
     touched; a docs change does not need the workspace. -->

```console
$ cargo test -p dataprof-core
test result: ok. 156 passed; 0 failed
```

Usual commands:

- Rust: `cargo test -p <crate>`, `cargo fmt --all`, `cargo clippy --all --all-targets -- -D warnings`
  (`rust-toolchain.toml` pins the toolchain CI uses).
- Python: `uv run --no-sync maturin develop`, `uv run --no-sync pytest python/tests/<file>.py -q`,
  `uv run --no-sync ruff format python/ .github/scripts/ .claude/skills/dataprof/scripts/`,
  `uv run --no-sync ruff check python/ .github/scripts/ .claude/skills/dataprof/scripts/`,
  `uv run --no-sync ty check python/`.
- Examples you touched: `cargo run --example <name>` (CI runs them).
- Report schema, only if a `ProfileReport` field or its Serde attributes changed:
  `cargo run --example generate_profile_schema`, `cargo test --test it profile_report_schema::`.
  See the [report schema release checklist](https://github.com/AndreaBozzo/dataprof/blob/HEAD/docs/CONTRIBUTING.md#report-schema-release-checklist).

</details>

<!-- Only if they apply: **Breaking change:** what breaks and what to do
     instead. **Feature flags:** which gate this. **Generated schema:** the
     regenerated artifact is included. Longer notes go in a PR comment. -->

---

<!-- One behaviour change, or one documentation/example slice, per PR. If an
     issue lists several scenarios, implementing one and leaving follow-ups is
     welcome. -->

New here? [docs/CONTRIBUTING.md](https://github.com/AndreaBozzo/dataprof/blob/HEAD/docs/CONTRIBUTING.md)
covers setup and the review process, and
[AGENTS.md](https://github.com/AndreaBozzo/dataprof/blob/HEAD/AGENTS.md)
is the condensed version of the same conventions.
