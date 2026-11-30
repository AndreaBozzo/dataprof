## What changed

<!-- The behaviour or problem, in a sentence or two. What does a user get that
     they did not have before, or what stops going wrong? -->

**Related issue:** Closes #

## Author

<!-- See "Contributions and AI tools" in docs/CONTRIBUTING.md. -->

- [ ] The issue is assigned to me, or a maintainer asked for this PR.
- [ ] I have read every line of this PR, can explain each change, and will answer the review myself.
- **AI tools used, and for what:** none / ...

## Acceptance criteria

<!-- One line per acceptance criterion of the issue: where it is met (the file,
     function or test), or that this PR leaves it out and why. Delete this
     section if the issue has no criteria. -->

- [ ] Criterion: met in `path/to/file` / left for a follow-up because ...

## Class of defect

<!-- For a fix: the class the reported case belongs to, and how much of it
     this PR covers. List the neighbouring values (other extremes, zero,
     empty, null), the input routes (sync and async, file and bytes, each
     engine, Python in-memory) and the report forms (the Rust document and the
     flat summary) the same code serves. Mark each one covered, with its test,
     or left out, with the reason. Name the earlier fix on the same lines, if
     any. Delete this section for a feature or a docs change. -->

- Covered: ...
- Left out: ...

## How it was verified

<!-- Replace the example below with the commands you actually ran and what they
     reported. Run the checks that match what you touched; a docs change does
     not need the workspace. -->

```console
$ cargo test -p dataprof-core
test result: ok. 156 passed; 0 failed
```

<details>
<summary>Commands by area (expand for the usual ones)</summary>

**Rust** — `rust-toolchain.toml` pins the toolchain CI uses, and rustup applies it locally:

```bash
cargo test -p <crate-you-changed>
cargo fmt --all
cargo clippy --all --all-targets -- -D warnings
```

**Python:**

```bash
uv run --no-sync maturin develop
uv run --no-sync pytest python/tests/<file-you-changed>.py -q
uv run --no-sync ruff format python/ .github/scripts/ .claude/skills/dataprof/scripts/
uv run --no-sync ruff check python/ .github/scripts/ .claude/skills/dataprof/scripts/
uv run --no-sync ty check python/
```

**Docs or examples** — build the examples you touched; CI runs them:

```bash
cargo run --example <example-you-changed>
```

**Serialized report schema** — only if you changed a `ProfileReport` field or its
Serde attributes. See the
[report schema release checklist](https://github.com/AndreaBozzo/dataprof/blob/HEAD/docs/CONTRIBUTING.md#report-schema-release-checklist):

```bash
cargo run --example generate_profile_schema
cargo test --test it profile_report_schema::
```

</details>

## Anything reviewers should know

<!-- Delete the lines that do not apply. -->

- **Breaking change:** what breaks, and what a user does instead.
- **Feature flags:** which flags gate this, and what happens without them.
- **Generated schema:** the regenerated artifact is included in this PR.

---

<!-- One behaviour change, or one documentation/example slice, per PR. If an
     issue lists several scenarios, implementing one and leaving follow-ups is
     welcome. -->

New here? [docs/CONTRIBUTING.md](https://github.com/AndreaBozzo/dataprof/blob/HEAD/docs/CONTRIBUTING.md)
covers setup and the review process, and
[AGENTS.md](https://github.com/AndreaBozzo/dataprof/blob/HEAD/AGENTS.md)
is the condensed version of the same conventions.
