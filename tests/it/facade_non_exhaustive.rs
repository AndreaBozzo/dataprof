//! Guard against exposing open `pub struct` / `pub enum` types through the
//! `dataprof` facade without an explicit decision (#1162).
//!
//! Every struct or enum re-exported from `crates/dataprof/src/lib.rs` must be:
//! - marked `#[non_exhaustive]`,
//! - closed to external struct literals by at least one non-`pub` field, or
//! - listed in [`OPEN_TYPE_ALLOWLIST`] with a written reason.
//!
//! Source-based rather than `rustdoc --output-format json` so it runs on stable
//! Rust with no extra dependency. It parses `pub use` statements in
//! `crates/dataprof/src/lib.rs` and scans workspace `.rs` files for matching
//! `pub struct` / `pub enum` declarations, their preceding attributes, and
//! their top-level field visibilities. It cannot see macro-generated items or
//! evaluate `#[cfg(...)]` predicates (it checks every declaration present in
//! the source files regardless of active features).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

/// Facade structs and enums intentionally left open, each with its reason.
///
/// Removing an entry fails the guard until the type is marked
/// `#[non_exhaustive]` or closed by a private field; marking a listed type
/// also fails the guard until the stale entry is removed.
/// Why an enum another workspace crate matches on stays exhaustive.
///
/// `#[non_exhaustive]` binds the other workspace crates as well, so each of
/// their matches would need a wildcard arm and a new variant would no longer
/// fail to compile where it must be handled. The lint that keeps that check,
/// `non_exhaustive_omitted_patterns`, is unstable (rust-lang/rust#89554);
/// mark these once it is stable.
const MATCHED_ACROSS_CRATES: &str =
    "matched exhaustively by another workspace crate; marking waits for rust-lang/rust#89554";

const OPEN_TYPE_ALLOWLIST: &[(&str, &str)] = &[
    ("AccuracyComparison", MATCHED_ACROSS_CRATES),
    ("AccuracyScoring", MATCHED_ACROSS_CRATES),
    ("CompletenessScoring", MATCHED_ACROSS_CRATES),
    ("ContributionCoverage", MATCHED_ACROSS_CRATES),
    ("DataFrameLibrary", MATCHED_ACROSS_CRATES),
    ("DataSource", MATCHED_ACROSS_CRATES),
    ("DataType", MATCHED_ACROSS_CRATES),
    ("DateForms", MATCHED_ACROSS_CRATES),
    ("DateStatistics", MATCHED_ACROSS_CRATES),
    ("DecimalSeparatorValues", MATCHED_ACROSS_CRATES),
    ("DeclaredTextTyping", MATCHED_ACROSS_CRATES),
    ("DistinctRatioUnits", MATCHED_ACROSS_CRATES),
    ("JsonErrorPolicy", MATCHED_ACROSS_CRATES),
    ("JsonNumberReading", MATCHED_ACROSS_CRATES),
    ("KeyColumnSource", MATCHED_ACROSS_CRATES),
    ("KeyUniquenessUnits", MATCHED_ACROSS_CRATES),
    ("LexicalClass", MATCHED_ACROSS_CRATES),
    ("Locale", MATCHED_ACROSS_CRATES),
    ("OutlierSpread", MATCHED_ACROSS_CRATES),
    ("OutlierUnits", MATCHED_ACROSS_CRATES),
    ("PatternMatchCount", MATCHED_ACROSS_CRATES),
    ("PrecisionScoring", MATCHED_ACROSS_CRATES),
    ("ProgressEvent", MATCHED_ACROSS_CRATES),
    ("QualityAnalysisStatus", MATCHED_ACROSS_CRATES),
    ("QualityDimension", MATCHED_ACROSS_CRATES),
    ("RangeRuleCount", MATCHED_ACROSS_CRATES),
    ("SampledScoreEstimator", MATCHED_ACROSS_CRATES),
    ("SemanticHintKind", MATCHED_ACROSS_CRATES),
    ("ShapeMomentEstimator", MATCHED_ACROSS_CRATES),
    ("SlashDateConsistency", MATCHED_ACROSS_CRATES),
    ("SlashDateOrder", MATCHED_ACROSS_CRATES),
    ("StatisticRounding", MATCHED_ACROSS_CRATES),
    ("StructParentNulls", MATCHED_ACROSS_CRATES),
    ("TemporalPairOrder", MATCHED_ACROSS_CRATES),
    ("TextLengthUnit", MATCHED_ACROSS_CRATES),
    ("TimelinessStaleness", MATCHED_ACROSS_CRATES),
    ("TruncationReason", MATCHED_ACROSS_CRATES),
    ("ValueFacts", MATCHED_ACROSS_CRATES),
    (
        "CsvParserConfig",
        "built with a struct literal or `..Default::default()`; marking needs a builder first",
    ),
    (
        "IsoQualityConfig",
        "built with a struct literal or `..Default::default()`; marking needs a builder first",
    ),
    (
        "JsonParserConfig",
        "built with a struct literal or `..Default::default()`; marking needs a builder first",
    ),
    (
        "NullTokensComparison",
        "closed three-valued comparison (Equal, Unequal, Unknown); cannot gain a fourth outcome",
    ),
    (
        "ParquetConfig",
        "built with a struct literal or `..Default::default()`; marking needs a builder first",
    ),
    (
        "QualityScoreWeights",
        "built with a struct literal or `..Default::default()`; marking needs a builder first",
    ),
];

/// Crate source roots searched when resolving facade re-exports.
const CRATE_SRC_ROOTS: &[(&str, &str)] = &[
    ("profiler", "crates/dataprof/src"),
    ("dataprof_core", "crates/dataprof-core/src"),
    ("dataprof_csv", "crates/dataprof-csv/src"),
    ("dataprof_json", "crates/dataprof-json/src"),
    ("dataprof_metrics", "crates/dataprof-metrics/src"),
    ("dataprof_parquet", "crates/dataprof-parquet/src"),
    ("dataprof_runtime", "crates/dataprof-runtime/src"),
];

/// External re-exports in `crates/dataprof/src/lib.rs` that live outside this
/// workspace.
const EXTERNAL_REEXPORTS: &[&str] = &["arrow", "chrono::NaiveDate"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TypeKind {
    Struct,
    Enum,
}

impl TypeKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Struct => "struct",
            Self::Enum => "enum",
        }
    }
}

#[derive(Debug, Clone)]
struct TypeDef {
    kind: TypeKind,
    file: String,
    line: usize,
    non_exhaustive: bool,
    has_private_field: bool,
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", dir.display()))
        .map(|entry| entry.expect("dir entry").path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

/// Extract `(source_key, exported_name)` pairs from `pub use` statements in
/// `crates/dataprof/src/lib.rs`, skipping `#[doc(hidden)]` and external crate
/// re-exports.
fn parse_facade_reexports(lib_rs: &str) -> Vec<(String, String)> {
    let lines: Vec<&str> = lib_rs.lines().collect();
    let mut out = Vec::new();
    let mut i = 0;

    while i < lines.len() {
        let trimmed = lines[i].trim();
        if !trimmed.starts_with("pub use ") {
            i += 1;
            continue;
        }

        // Check contiguous attribute lines directly above `pub use`.
        let mut doc_hidden = false;
        let mut j = i;
        while j > 0 {
            j -= 1;
            let prev = lines[j].trim();
            if prev.starts_with("#[") {
                if prev.contains("doc(hidden)") {
                    doc_hidden = true;
                }
            } else if prev.is_empty() || prev.starts_with("//") {
                continue;
            } else {
                break;
            }
        }

        let mut stmt = trimmed.to_string();
        while !stmt.ends_with(';') && i + 1 < lines.len() {
            i += 1;
            stmt.push(' ');
            stmt.push_str(lines[i].trim());
        }
        i += 1;

        if doc_hidden {
            continue;
        }

        let body = stmt
            .strip_prefix("pub use ")
            .and_then(|s| s.strip_suffix(';'))
            .expect("pub use statement ends with `;`")
            .trim();

        if EXTERNAL_REEXPORTS.contains(&body) {
            continue;
        }

        if let Some((prefix, rest)) = body.split_once("::{") {
            let items = rest
                .strip_suffix('}')
                .unwrap_or_else(|| panic!("unexpected pub use syntax: {stmt}"));
            let source_key = prefix.trim().to_string();
            for raw in items.split(',') {
                let item = raw.trim();
                if item.is_empty() {
                    continue;
                }
                let name = item.split_whitespace().next().expect("item name");
                out.push((source_key.clone(), name.to_string()));
            }
        } else if let Some((prefix, item)) = body.rsplit_once("::") {
            let source_key = prefix.split("::").next().unwrap_or(prefix).trim();
            let name = item.split_whitespace().next().expect("item name");
            out.push((source_key.to_string(), name.to_string()));
        } else {
            panic!("unrecognized `pub use` in facade: {stmt}");
        }
    }

    out
}

/// Strip a `//` line comment (ignoring `//` inside simple string literals).
fn strip_line_comment(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut in_string = false;
    let mut escape = false;
    for i in 0..bytes.len() {
        let b = bytes[i];
        if in_string {
            if escape {
                escape = false;
            } else if b == b'\\' {
                escape = true;
            } else if b == b'"' {
                in_string = false;
            }
        } else if b == b'"' {
            in_string = true;
        } else if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            return &line[..i];
        }
    }
    line
}

/// Return true if `#[non_exhaustive]` appears in the attribute block directly
/// above `decl_idx`.
fn has_non_exhaustive_attr(lines: &[&str], decl_idx: usize) -> bool {
    let mut k = decl_idx;
    let mut bracket_depth: i32 = 0;

    while k > 0 {
        k -= 1;
        let trimmed = lines[k].trim();
        if trimmed.is_empty() || trimmed.starts_with("//") {
            continue;
        }
        if bracket_depth > 0 {
            if trimmed.contains("non_exhaustive") {
                return true;
            }
            let code = strip_line_comment(trimmed);
            bracket_depth += code.matches(']').count() as i32 - code.matches('[').count() as i32;
            continue;
        }
        if trimmed.starts_with("#[") {
            let compact: String = trimmed.chars().filter(|c| !c.is_whitespace()).collect();
            if compact.contains("#[non_exhaustive]") {
                return true;
            }
            continue;
        }
        if trimmed.ends_with(']') {
            let code = strip_line_comment(trimmed);
            bracket_depth += code.matches(']').count() as i32 - code.matches('[').count() as i32;
            if trimmed.contains("non_exhaustive") {
                return true;
            }
            continue;
        }
        break;
    }

    false
}

/// Check whether a `pub struct` starting at `decl_idx` has any field that is
/// private to external crates (no visibility modifier, or `pub(...)`).
fn struct_has_private_field(lines: &[&str], decl_idx: usize) -> bool {
    // Collect the struct declaration through its terminating `;` or matching `}`.
    let mut body = String::new();
    let mut brace_depth: i32 = 0;
    let mut saw_brace = false;

    for &line in &lines[decl_idx..] {
        let code = strip_line_comment(line);
        body.push_str(code);
        body.push('\n');

        if !saw_brace {
            if code.contains('{') {
                saw_brace = true;
            } else if code.contains(';') {
                // Unit struct (`pub struct Foo;`) or tuple struct (`pub struct Foo(T);`).
                if let (Some(open), Some(close)) = (body.find('('), body.rfind(')')) {
                    let inner = body[open + 1..close].trim();
                    if inner.is_empty() {
                        return false;
                    }
                    return split_top_level_commas(inner)
                        .into_iter()
                        .any(|field| !is_externally_pub(field.trim()));
                }
                return false;
            }
        }

        if saw_brace {
            brace_depth += code.matches('{').count() as i32 - code.matches('}').count() as i32;
            if brace_depth <= 0 {
                break;
            }
        }
    }

    let (Some(open), Some(close)) = (body.find('{'), body.rfind('}')) else {
        return false;
    };
    let inner = &body[open + 1..close];

    for raw_field in split_top_level_commas(inner) {
        let field = strip_leading_attributes(raw_field.trim());
        if field.is_empty() {
            continue;
        }
        if !is_externally_pub(field) {
            return true;
        }
    }
    false
}

/// Split `s` on commas that are not inside `(...)`, `[...]`, `{...}`, or `<...>`.
fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut paren = 0usize;
    let mut bracket = 0usize;
    let mut brace = 0usize;
    let mut angle = 0usize;
    let mut in_string = false;
    let mut escape = false;

    let bytes = s.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if in_string {
            if escape {
                escape = false;
            } else if b == b'\\' {
                escape = true;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'(' => paren += 1,
            b')' => paren = paren.saturating_sub(1),
            b'[' => bracket += 1,
            b']' => bracket = bracket.saturating_sub(1),
            b'{' => brace += 1,
            b'}' => brace = brace.saturating_sub(1),
            b'<' => angle += 1,
            b'>' => angle = angle.saturating_sub(1),
            b',' if paren == 0 && bracket == 0 && brace == 0 && angle == 0 => {
                parts.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if start < s.len() {
        parts.push(&s[start..]);
    }
    parts
}

/// Strip zero or more leading `#[...]` attributes (including multi-line ones).
fn strip_leading_attributes(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if !s.starts_with("#[") {
            return s;
        }
        let mut depth = 0usize;
        let mut in_string = false;
        let mut escape = false;
        let mut end = None;
        for (i, b) in s.bytes().enumerate() {
            if in_string {
                if escape {
                    escape = false;
                } else if b == b'\\' {
                    escape = true;
                } else if b == b'"' {
                    in_string = false;
                }
                continue;
            }
            match b {
                b'"' => in_string = true,
                b'[' => depth += 1,
                b']' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        end = Some(i + 1);
                        break;
                    }
                }
                _ => {}
            }
        }
        let Some(after) = end else {
            return s;
        };
        s = &s[after..];
    }
}

/// True only for unrestricted `pub <ident>` (not `pub(crate)`, `pub(super)`,
/// or private fields).
fn is_externally_pub(field: &str) -> bool {
    let Some(rest) = field.strip_prefix("pub") else {
        return false;
    };
    let Some(first) = rest.chars().next() else {
        return false;
    };
    if !first.is_whitespace() {
        return false;
    }
    !rest.trim_start().starts_with('(')
}

fn match_pub_decl<'a>(line: &'a str, keyword: &str) -> Option<&'a str> {
    let trimmed = line.trim_start();
    let rest = trimmed.strip_prefix("pub ")?;
    let rest = rest.trim_start();
    // Skip `pub const fn` / `pub async fn` / `pub unsafe fn` prefixes when looking for `fn`.
    let rest = if keyword == "fn" {
        rest.strip_prefix("const ")
            .or_else(|| rest.strip_prefix("async "))
            .or_else(|| rest.strip_prefix("unsafe "))
            .unwrap_or(rest)
            .trim_start()
    } else {
        rest
    };
    let after_kw = rest.strip_prefix(keyword)?;
    let first = after_kw.chars().next()?;
    if !first.is_whitespace() {
        return None;
    }
    let ident_start = after_kw.trim_start();
    let end = ident_start
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(ident_start.len());
    let name = &ident_start[..end];
    (!name.is_empty()).then_some(name)
}

struct SourceIndex {
    types: BTreeMap<String, Vec<TypeDef>>,
    non_types: BTreeSet<String>,
}

/// Index every top-level `pub struct` / `pub enum` and non-type public item in
/// a set of `.rs` files.
fn index_sources(root: &Path, files: &[PathBuf]) -> SourceIndex {
    let mut types: BTreeMap<String, Vec<TypeDef>> = BTreeMap::new();
    let mut non_types: BTreeSet<String> = BTreeSet::new();

    for path in files {
        let rel = path
            .strip_prefix(root)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        let text = fs::read_to_string(path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        let lines: Vec<&str> = text.lines().collect();

        for (idx, &line) in lines.iter().enumerate() {
            // Only consider unindented declarations so nested test helpers
            // inside `mod tests` do not collide with crate-level items.
            if line.starts_with(char::is_whitespace) {
                continue;
            }
            if let Some(name) = match_pub_decl(line, "struct") {
                types.entry(name.to_string()).or_default().push(TypeDef {
                    kind: TypeKind::Struct,
                    file: rel.clone(),
                    line: idx + 1,
                    non_exhaustive: has_non_exhaustive_attr(&lines, idx),
                    has_private_field: struct_has_private_field(&lines, idx),
                });
            } else if let Some(name) = match_pub_decl(line, "enum") {
                types.entry(name.to_string()).or_default().push(TypeDef {
                    kind: TypeKind::Enum,
                    file: rel.clone(),
                    line: idx + 1,
                    non_exhaustive: has_non_exhaustive_attr(&lines, idx),
                    has_private_field: false,
                });
            } else {
                for kw in ["fn", "const", "type", "trait", "static"] {
                    if let Some(name) = match_pub_decl(line, kw) {
                        non_types.insert(name.to_string());
                        break;
                    }
                }
            }
        }
    }

    SourceIndex { types, non_types }
}

#[test]
fn facade_types_are_non_exhaustive_private_closed_or_allowlisted() {
    let root = workspace_root();
    let facade_path = root.join("crates/dataprof/src/lib.rs");
    let facade_text = fs::read_to_string(&facade_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", facade_path.display()));
    let reexports = parse_facade_reexports(&facade_text);
    assert!(
        !reexports.is_empty(),
        "parsed zero re-exports from crates/dataprof/src/lib.rs"
    );

    let mut per_crate_files: BTreeMap<&str, Vec<PathBuf>> = BTreeMap::new();
    let mut all_files: Vec<PathBuf> = Vec::new();
    for &(key, rel_dir) in CRATE_SRC_ROOTS {
        let mut files = Vec::new();
        collect_rs_files(&root.join(rel_dir), &mut files);
        all_files.extend(files.iter().cloned());
        per_crate_files.insert(key, files);
    }

    let mut per_crate_index: BTreeMap<&str, SourceIndex> = BTreeMap::new();
    for (&key, files) in &per_crate_files {
        per_crate_index.insert(key, index_sources(&root, files));
    }
    let all_index = index_sources(&root, &all_files);

    let allowlist: BTreeMap<&str, &str> = OPEN_TYPE_ALLOWLIST.iter().copied().collect();
    assert_eq!(
        allowlist.len(),
        OPEN_TYPE_ALLOWLIST.len(),
        "duplicate entries in OPEN_TYPE_ALLOWLIST"
    );
    for (&name, &reason) in &allowlist {
        assert!(
            !reason.trim().is_empty(),
            "allowlist entry `{name}` must state a reason"
        );
    }

    let mut violations = Vec::new();
    let mut unresolved = Vec::new();
    let mut allowlist_seen: BTreeSet<String> = BTreeSet::new();

    // Check any `pub struct` / `pub enum` declared directly in `crates/dataprof/src/lib.rs`.
    let direct_index = index_sources(&root, &[facade_path]);
    for (name, defs) in direct_index.types {
        for def in defs {
            if !def.non_exhaustive && !def.has_private_field {
                if allowlist.contains_key(name.as_str()) {
                    allowlist_seen.insert(name.clone());
                } else {
                    violations.push(format!(
                        "{name} ({}) at {}:{}",
                        def.kind.as_str(),
                        def.file,
                        def.line
                    ));
                }
            }
        }
    }

    // Check every symbol re-exported through `crates/dataprof/src/lib.rs`.
    for (source_key, name) in &reexports {
        let crate_defs = per_crate_index
            .get(source_key.as_str())
            .and_then(|idx| idx.types.get(name));
        let defs = crate_defs.or_else(|| all_index.types.get(name));

        if let Some(defs) = defs {
            assert_eq!(
                defs.len(),
                1,
                "ambiguous definitions for facade type `{name}`: {defs:?}"
            );
            let def = &defs[0];
            if def.non_exhaustive || def.has_private_field {
                continue;
            }
            if allowlist.contains_key(name.as_str()) {
                allowlist_seen.insert(name.clone());
            } else {
                violations.push(format!(
                    "{name} ({}) at {}:{}",
                    def.kind.as_str(),
                    def.file,
                    def.line
                ));
            }
        } else if !all_index.non_types.contains(name) {
            unresolved.push(format!("{source_key}::{name}"));
        }
    }

    let stale_allowlist: Vec<&str> = allowlist
        .keys()
        .copied()
        .filter(|name| !allowlist_seen.contains(*name))
        .collect();

    assert!(
        unresolved.is_empty(),
        "facade re-export(s) could not be resolved in workspace sources:\n  {}",
        unresolved.join("\n  ")
    );
    assert!(
        violations.is_empty(),
        "open facade type(s) must be #[non_exhaustive], closed by a private field, or \
         allowlisted with a reason in tests/it/facade_non_exhaustive.rs:\n  {}",
        violations.join("\n  ")
    );
    assert!(
        stale_allowlist.is_empty(),
        "stale OPEN_TYPE_ALLOWLIST entry/entries (already closed, marked #[non_exhaustive], \
         or no longer re-exported from the facade):\n  {}",
        stale_allowlist.join("\n  ")
    );
}

#[test]
fn data_source_and_parquet_metadata_support_partial_eq() {
    use dataprof::{DataSource, FileFormat, ParquetMetadata};

    let meta_a = ParquetMetadata::new(2, "SNAPPY", 2, "id: Int64", 1_024, Some(2_048));
    let meta_b = ParquetMetadata::new(2, "SNAPPY", 2, "id: Int64", 1_024, Some(2_048));
    let meta_c = ParquetMetadata::new(4, "ZSTD", 2, "id: Int64", 512, Some(2_048));
    assert_eq!(meta_a, meta_b);
    assert_ne!(meta_a, meta_c);

    let file_a = DataSource::File {
        path: "orders.parquet".to_string(),
        format: FileFormat::Parquet,
        size_bytes: 1_024,
        modified_at: None,
        parquet_metadata: Some(meta_a),
        csv_metadata: None,
    };
    let file_b = DataSource::File {
        path: "orders.parquet".to_string(),
        format: FileFormat::Parquet,
        size_bytes: 1_024,
        modified_at: None,
        parquet_metadata: Some(meta_b),
        csv_metadata: None,
    };
    let file_c = DataSource::File {
        path: "orders.parquet".to_string(),
        format: FileFormat::Parquet,
        size_bytes: 1_024,
        modified_at: None,
        parquet_metadata: Some(meta_c),
        csv_metadata: None,
    };
    assert_eq!(file_a, file_b);
    assert_ne!(file_a, file_c);

    let stream_a = DataSource::Stream {
        topic: "events".to_string(),
        batch_id: "batch-1".to_string(),
        partition: Some(0),
        consumer_group: None,
        source_system: None,
        format: Some(FileFormat::Arrow),
        session_id: None,
        first_record_at: None,
        last_record_at: None,
        csv_metadata: None,
    };
    let stream_b = DataSource::Stream {
        topic: "events".to_string(),
        batch_id: "batch-2".to_string(),
        partition: Some(0),
        consumer_group: None,
        source_system: None,
        format: Some(FileFormat::Arrow),
        session_id: None,
        first_record_at: None,
        last_record_at: None,
        csv_metadata: None,
    };
    assert_eq!(stream_a, stream_a.clone());
    assert_ne!(stream_a, stream_b);
}
