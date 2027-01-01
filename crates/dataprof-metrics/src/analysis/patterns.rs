use dataprof_core::{ColumnNullMatcher, SENSITIVE_PATTERN_MIN_CONFIDENCE, is_sensitive_pattern};
use regex::{Regex, RegexSet};
use std::sync::LazyLock;

use crate::analysis::validators;
use crate::types::{Locale, Pattern, PatternCategory};

/// Internal pattern definition with metadata for overlap resolution and confidence scoring.
struct PatternDef {
    name: &'static str,
    regex: Regex,
    category: PatternCategory,
    /// 0-255: higher = more structurally specific regex (fewer false positives).
    specificity: u8,
    /// Locale this pattern belongs to, or None for universal patterns.
    locale: Option<Locale>,
    /// Per-pattern minimum match percentage to report (replaces uniform 5% threshold).
    min_threshold: f64,
    /// Optional semantic validator run on regex-matched values.
    /// A regex match counts only when this validator accepts the value.
    validator: Option<fn(&str) -> bool>,
}

/// Public metadata for a pattern detector.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct PatternMetadata {
    /// Pattern name (e.g. "Email", "Phone (US)", "UUID").
    pub name: String,
    /// Regex used for detection.
    pub regex: String,
    /// Semantic category for the detected values.
    pub category: PatternCategory,
    /// ISO 3166-1 alpha-2 locale for locale-specific patterns.
    pub locale: Option<String>,
    /// Minimum percentage of non-null values that must match before reporting.
    pub min_threshold: f64,
}

// Pre-compile pattern definitions with metadata for better detection accuracy.
// Specificity values encode how structurally unique each regex is:
//   95 = very specific (Codice Fiscale: letter/digit/letter alternation)
//   30 = very broad (File paths, bare digit sequences)
// Per-pattern thresholds compensate for broad regexes that produce false positives.
const PATTERN_COUNT: usize = 35;
const _: () = assert!(PATTERN_COUNT <= u64::BITS as usize);
static PATTERN_DEFS: LazyLock<[PatternDef; PATTERN_COUNT]> = LazyLock::new(|| {
    [
        PatternDef {
            name: "Email",
            regex: Regex::new(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$")
                .expect("BUG: Invalid regex for Email"),
            category: PatternCategory::Contact,
            specificity: 80,
            locale: None,
            min_threshold: 3.0,
            validator: None,
        },
        PatternDef {
            name: "Phone (US)",
            // Separators come between every group or not at all: a single dot
            // would claim decimals such as `301.4567891` or `212555.0123`, and
            // a dot after the country code `1.2125550123`. A parenthesised
            // area code is unambiguous and may stand alone.
            regex: Regex::new(r"^(?:(?:\+?1[-.\s]?)?(?:\([0-9]{3}\)[-.\s]?[0-9]{3}[-.\s]?|[0-9]{3}[-.\s][0-9]{3}[-.\s])[0-9]{4}|(?:\+?1[-\s]?)?[0-9]{10})$")
                .expect("BUG: Invalid regex for Phone (US)"),
            category: PatternCategory::Contact,
            specificity: 70,
            locale: Some(Locale::Us),
            min_threshold: 5.0,
            validator: Some(validators::validate_phone_us),
        },
        PatternDef {
            name: "Phone (IT)",
            // The domestic form needs a space or hyphen after the prefix: a
            // dot there would claim decimals such as `310.123456`.
            regex: Regex::new(r"^(?:(?:\+39|0039)[-.\s]?(?:0[0-9]{1,3}|3[0-9]{2})[-.\s]?|(?:0[0-9]{1,3}|3[0-9]{2})[-\s])[0-9]{5,8}$")
                .expect("BUG: Invalid regex for Phone (IT)"),
            category: PatternCategory::Contact,
            specificity: 70,
            locale: Some(Locale::It),
            min_threshold: 5.0,
            validator: None,
        },
        PatternDef {
            name: "URL",
            regex: Regex::new(r"^(?:https?|ftps?)://[^\s/$.?#].[^\s]*$")
                .expect("BUG: Invalid regex for URL"),
            category: PatternCategory::Network,
            specificity: 70,
            locale: None,
            min_threshold: 5.0,
            validator: None,
        },
        PatternDef {
            name: "UUID",
            regex: Regex::new(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
                .expect("BUG: Invalid regex for UUID"),
            category: PatternCategory::Identifier,
            specificity: 85,
            locale: None,
            min_threshold: 3.0,
            validator: None,
        },
        PatternDef {
            name: "IPv4",
            regex: Regex::new(r"^(?:(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$")
                .expect("BUG: Invalid regex for IPv4"),
            category: PatternCategory::Network,
            specificity: 65,
            locale: None,
            min_threshold: 3.0,
            validator: None,
        },
        PatternDef {
            name: "IPv6",
            // Pre-filter: hex groups with at least one colon, including :: compression.
            // The validator (Ipv6Addr::from_str) does the real validation.
            regex: Regex::new(r"^[0-9a-fA-F]*:[0-9a-fA-F:.]*$")
                .expect("BUG: Invalid regex for IPv6"),
            category: PatternCategory::Network,
            specificity: 75,
            locale: None,
            min_threshold: 3.0,
            validator: Some(validators::validate_ipv6),
        },
        PatternDef {
            name: "MAC Address",
            regex: Regex::new(r"^([0-9A-Fa-f]{2}[:-]){5}([0-9A-Fa-f]{2})$")
                .expect("BUG: Invalid regex for MAC Address"),
            category: PatternCategory::Network,
            specificity: 80,
            locale: None,
            min_threshold: 5.0,
            validator: None,
        },
        PatternDef {
            name: "Geographic Coordinates",
            regex: Regex::new(r"^[-+]?([1-8]?[0-9]\.[0-9]+|90\.0+),\s*[-+]?(180\.0+|(?:1[0-7][0-9]|[1-9]?[0-9])\.[0-9]+)$")
                .expect("BUG: Invalid regex for Geographic Coordinates"),
            category: PatternCategory::Geographic,
            specificity: 75,
            locale: None,
            min_threshold: 5.0,
            validator: Some(validators::validate_coordinates),
        },
        PatternDef {
            name: "IBAN",
            regex: Regex::new(r"^[A-Za-z]{2}[0-9]{2}(?:\s*[A-Za-z0-9]){1,30}$")
                .expect("BUG: Invalid regex for IBAN"),
            category: PatternCategory::Financial,
            specificity: 90,
            locale: None,
            min_threshold: 5.0,
            validator: Some(validate_printed_iban),
        },
        PatternDef {
            name: "Codice Fiscale (IT)",
            regex: Regex::new(r"^[A-Z]{6}\d{2}[A-Z]\d{2}[A-Z]\d{3}[A-Z]$")
                .expect("BUG: Invalid regex for Codice Fiscale"),
            category: PatternCategory::Identifier,
            specificity: 95,
            locale: Some(Locale::It),
            min_threshold: 5.0,
            validator: Some(validators::validate_codice_fiscale),
        },
        PatternDef {
            name: "P.IVA (IT)",
            regex: Regex::new(r"^\d{11}$")
                .expect("BUG: Invalid regex for P.IVA"),
            category: PatternCategory::Identifier,
            specificity: 40,
            locale: Some(Locale::It),
            min_threshold: 25.0,
            validator: Some(validators::validate_piva_it),
        },
        PatternDef {
            name: "CAP (IT)",
            regex: Regex::new(r"^\d{5}$")
                .expect("BUG: Invalid regex for CAP"),
            category: PatternCategory::Geographic,
            specificity: 35,
            locale: Some(Locale::It),
            min_threshold: 20.0,
            validator: Some(validators::validate_cap_it),
        },
        PatternDef {
            name: "ZIP Code (US)",
            regex: Regex::new(r"^\d{5}(-\d{4})?$")
                .expect("BUG: Invalid regex for ZIP Code"),
            category: PatternCategory::Geographic,
            specificity: 35,
            locale: Some(Locale::Us),
            min_threshold: 15.0,
            validator: None,
        },
        PatternDef {
            name: "File Path (Unix)",
            regex: Regex::new(r"^(/[^/\x00]+)+/?$")
                .expect("BUG: Invalid regex for Unix File Path"),
            category: PatternCategory::FilePath,
            specificity: 30,
            locale: None,
            min_threshold: 10.0,
            validator: None,
        },
        PatternDef {
            name: "File Path (Windows)",
            regex: Regex::new(r##"^[A-Z]:\\(?:[^\\/:*?"<>|\r\n]+\\)*[^\\/:*?"<>|\r\n]*$"##)
                .expect("BUG: Invalid regex for Windows File Path"),
            category: PatternCategory::FilePath,
            specificity: 30,
            locale: None,
            min_threshold: 10.0,
            validator: None,
        },
        // ---- Phase 3 additions ----
        PatternDef {
            name: "Credit Card",
            regex: Regex::new(r"^[0-9]{4}[\s-]?[0-9]{4}[\s-]?[0-9]{4}[\s-]?[0-9]{1,4}$")
                .expect("BUG: Invalid regex for Credit Card"),
            category: PatternCategory::Financial,
            specificity: 60,
            locale: None,
            min_threshold: 10.0,
            validator: Some(validators::validate_credit_card),
        },
        PatternDef {
            name: "SSN (US)",
            regex: Regex::new(r"^\d{3}-?\d{2}-?\d{4}$")
                .expect("BUG: Invalid regex for SSN (US)"),
            category: PatternCategory::Identifier,
            specificity: 70,
            locale: Some(Locale::Us),
            min_threshold: 10.0,
            validator: Some(validators::validate_ssn_us),
        },
        PatternDef {
            name: "UK Postcode",
            regex: Regex::new(r"^[A-Z]{1,2}\d[A-Z\d]?\s?\d[A-Z]{2}$")
                .expect("BUG: Invalid regex for UK Postcode"),
            category: PatternCategory::Geographic,
            specificity: 50,
            locale: Some(Locale::Gb),
            min_threshold: 15.0,
            validator: None,
        },
        PatternDef {
            name: "German PLZ",
            regex: Regex::new(r"^\d{5}$")
                .expect("BUG: Invalid regex for German PLZ"),
            category: PatternCategory::Geographic,
            specificity: 30,
            locale: Some(Locale::De),
            min_threshold: 20.0,
            validator: None,
        },
        PatternDef {
            name: "Canadian Postal Code",
            regex: Regex::new(r"^[A-Z]\d[A-Z]\s?\d[A-Z]\d$")
                .expect("BUG: Invalid regex for Canadian Postal Code"),
            category: PatternCategory::Geographic,
            specificity: 50,
            locale: Some(Locale::Ca),
            min_threshold: 15.0,
            validator: None,
        },
        PatternDef {
            name: "French Code Postal",
            regex: Regex::new(r"^\d{5}$")
                .expect("BUG: Invalid regex for French Code Postal"),
            category: PatternCategory::Geographic,
            specificity: 30,
            locale: Some(Locale::Fr),
            min_threshold: 20.0,
            validator: None,
        },
        PatternDef {
            name: "Hex Color",
            regex: Regex::new(r"^#[0-9a-fA-F]{6}$")
                .expect("BUG: Invalid regex for Hex Color"),
            category: PatternCategory::Other,
            specificity: 60,
            locale: None,
            min_threshold: 10.0,
            validator: None,
        },
        PatternDef {
            name: "SWIFT/BIC",
            regex: Regex::new(r"^[A-Z]{6}[A-Z0-9]{2}([A-Z0-9]{3})?$")
                .expect("BUG: Invalid regex for SWIFT/BIC"),
            category: PatternCategory::Financial,
            specificity: 75,
            locale: None,
            min_threshold: 10.0,
            validator: Some(validators::validate_bic),
        },
        PatternDef {
            name: "Currency",
            regex: Regex::new(r"^[$€£¥₹]\s?-?\d{1,3}([,.\s]\d{3})*([.,]\d{1,2})?$|^-?\d{1,3}([,.\s]\d{3})*([.,]\d{1,2})?\s?[$€£¥₹]$")
                .expect("BUG: Invalid regex for Currency"),
            category: PatternCategory::Other,
            specificity: 40,
            locale: None,
            min_threshold: 15.0,
            validator: None,
        },
        PatternDef {
            name: "Percentage",
            regex: Regex::new(r"^-?\d+([.,]\d+)?\s?%$")
                .expect("BUG: Invalid regex for Percentage"),
            category: PatternCategory::Other,
            specificity: 35,
            locale: None,
            min_threshold: 15.0,
            validator: None,
        },
        // ---- IoT / coded identifier patterns ----
        PatternDef {
            name: "Alphanumeric Code",
            regex: Regex::new(r"^[A-Z]{2,}[_-]\d{2,}$")
                .expect("BUG: Invalid regex for Alphanumeric Code"),
            category: PatternCategory::Identifier,
            specificity: 15,
            locale: None,
            min_threshold: 30.0,
            validator: None,
        },
        PatternDef {
            name: "Scientific Notation",
            regex: Regex::new(r"^[-+]?\d+(\.\d+)?[eE][-+]?\d+$")
                .expect("BUG: Invalid regex for Scientific Notation"),
            category: PatternCategory::Other,
            specificity: 20,
            locale: None,
            min_threshold: 20.0,
            validator: None,
        },
        PatternDef {
            name: "Labeled Identifier",
            regex: Regex::new(r"^[A-Za-z]+[_-][A-Za-z0-9]+$")
                .expect("BUG: Invalid regex for Labeled Identifier"),
            category: PatternCategory::Identifier,
            specificity: 10,
            locale: None,
            min_threshold: 35.0,
            validator: None,
        },
        // ---- Date patterns (unified from DATE_PATTERN_REGEXES) ----
        PatternDef {
            name: "Date (ISO)",
            regex: Regex::new(crate::analysis::inference::DATE_ISO_PATTERN)
                .expect("BUG: Invalid regex for Date (ISO)"),
            category: PatternCategory::Other,
            specificity: 50,
            locale: None,
            min_threshold: 5.0,
            validator: None,
        },
        PatternDef {
            name: "Date (slash)",
            regex: Regex::new(crate::analysis::inference::DATE_SLASH_PATTERN)
                .expect("BUG: Invalid regex for Date (slash)"),
            category: PatternCategory::Other,
            specificity: 50,
            locale: None,
            min_threshold: 5.0,
            validator: None,
        },
        PatternDef {
            name: "Date (EU dash)",
            regex: Regex::new(crate::analysis::inference::DATE_DASH_PATTERN)
                .expect("BUG: Invalid regex for Date (EU dash)"),
            category: PatternCategory::Other,
            specificity: 50,
            locale: None,
            min_threshold: 5.0,
            validator: None,
        },
        PatternDef {
            name: "Date (YYYY/MM/DD)",
            regex: Regex::new(crate::analysis::inference::DATE_YEAR_SLASH_PATTERN)
                .expect("BUG: Invalid regex for Date (YYYY/MM/DD)"),
            category: PatternCategory::Other,
            specificity: 50,
            locale: None,
            min_threshold: 5.0,
            validator: None,
        },
        PatternDef {
            name: "Date (EU dot)",
            regex: Regex::new(crate::analysis::inference::DATE_DOT_PATTERN)
                .expect("BUG: Invalid regex for Date (EU dot)"),
            category: PatternCategory::Other,
            specificity: 50,
            locale: None,
            min_threshold: 5.0,
            validator: None,
        },
        PatternDef {
            name: "DateTime (ISO)",
            regex: Regex::new(crate::analysis::inference::ISO_DATETIME_PATTERN)
                .expect("BUG: Invalid regex for DateTime (ISO)"),
            category: PatternCategory::Other,
            specificity: 55,
            locale: None,
            min_threshold: 5.0,
            validator: Some(validate_iso_datetime),
        },
    ]
});

/// The full catalogue shares one regex search when many candidates remain.
static REGEX_SET: LazyLock<RegexSet> = LazyLock::new(|| {
    let patterns: Vec<&str> = PATTERN_DEFS.iter().map(|d| d.regex.as_str()).collect();
    RegexSet::new(&patterns).expect("BUG: Failed to compile RegexSet from PATTERN_DEFS")
});

mod prefilter {
    use super::{LazyLock, PATTERN_DEFS};
    use regex_syntax::hir::{Class, Hir, HirKind, Look};

    // A value's facts are a set of byte classes. Grouping all non-ASCII bytes
    // together deliberately leaves Unicode digits and whitespace to the regex.
    const DIGIT: usize = 1;
    const NON_ASCII: usize = 1 << 11;
    const FACTS_COUNT: usize = 1 << 12;
    const BYTE_CLASSES: [usize; 256] = {
        let mut classes = [NON_ASCII; 256];
        let mut byte = 0;
        while byte < 128 {
            classes[byte] = match byte as u8 {
                b'0'..=b'9' => DIGIT,
                b'e' | b'E' => 1 << 1,
                b'a'..=b'z' => 1 << 2,
                b'A'..=b'Z' => 1 << 3,
                b'@' => 1 << 4,
                b':' => 1 << 5,
                b'/' => 1 << 6,
                b'.' => 1 << 7,
                b'-' => 1 << 8,
                b'_' => 1 << 9,
                _ => 1 << 10,
            };
            byte += 1;
        }
        classes
    };
    const LONG_VALUE: usize = 65;

    struct Prefilter {
        by_length: [u64; LONG_VALUE + 1],
        by_first: [u64; 256],
        by_last: [u64; 256],
        by_facts: [u64; FACTS_COUNT],
    }

    static PREFILTER: LazyLock<Prefilter> = LazyLock::new(|| {
        let mut filter = Prefilter {
            by_length: [0; LONG_VALUE + 1],
            by_first: [0; 256],
            by_last: [0; 256],
            by_facts: [0; FACTS_COUNT],
        };
        for (index, def) in PATTERN_DEFS.iter().enumerate() {
            let bit = 1 << index;
            let hir = regex_syntax::parse(def.regex.as_str()).expect("already compiled as a Regex");
            let properties = hir.properties();
            let anchored = properties.look_set_prefix().contains(Look::Start)
                && properties.look_set_suffix().contains(Look::End);
            let (min, max, shape) = if anchored {
                (
                    properties.minimum_len().unwrap_or(0).min(LONG_VALUE),
                    properties
                        .maximum_len()
                        .unwrap_or(LONG_VALUE)
                        .min(LONG_VALUE),
                    Shape::from_hir(&hir),
                )
            } else {
                // A substring match does not constrain the whole input.
                (0, LONG_VALUE, Shape::unrestricted())
            };
            for mask in &mut filter.by_length[min..=max] {
                *mask |= bit;
            }
            for (byte, class) in BYTE_CLASSES.into_iter().enumerate() {
                if shape.first & class != 0 {
                    filter.by_first[byte] |= bit;
                }
                if shape.last & class != 0 {
                    filter.by_last[byte] |= bit;
                }
            }
            for (facts, mask) in filter.by_facts.iter_mut().enumerate() {
                if facts & !shape.allowed == 0
                    && shape.required.iter().all(|group| facts & group != 0)
                {
                    *mask |= bit;
                }
            }
        }
        filter
    });

    /// Possible regex matches before checking semantics or locale. A parsed
    /// integer is already known to be ASCII digits with an optional sign.
    pub(super) fn candidates(value: &str, parsed_integer: bool) -> u64 {
        let filter = &*PREFILTER;
        let bytes = value.as_bytes();
        let by_length = filter.by_length[bytes.len().min(LONG_VALUE)];
        let [first, ..] = bytes else {
            return by_length;
        };
        let candidates = by_length
            & filter.by_first[usize::from(*first)]
            & filter.by_last[usize::from(bytes[bytes.len() - 1])];
        if candidates == 0 {
            return 0;
        }
        let facts = if parsed_integer {
            DIGIT | BYTE_CLASSES[usize::from(*first)]
        } else {
            bytes
                .iter()
                .fold(0, |facts, &byte| facts | BYTE_CLASSES[usize::from(byte)])
        };
        candidates & filter.by_facts[facts]
    }

    #[derive(Default)]
    struct Shape {
        first: usize,
        last: usize,
        allowed: usize,
        // A match must contain at least one byte from each class group.
        required: Vec<usize>,
    }

    impl Shape {
        fn unrestricted() -> Self {
            Self {
                first: FACTS_COUNT - 1,
                last: FACTS_COUNT - 1,
                allowed: FACTS_COUNT - 1,
                required: Vec::new(),
            }
        }

        fn from_hir(hir: &Hir) -> Self {
            match hir.kind() {
                HirKind::Empty | HirKind::Look(_) => Self::default(),
                HirKind::Literal(literal) => {
                    let classes = |byte: u8| BYTE_CLASSES[usize::from(byte)];
                    let required: Vec<_> = literal.0.iter().copied().map(classes).collect();
                    Self {
                        first: classes(literal.0[0]),
                        last: classes(literal.0[literal.0.len() - 1]),
                        allowed: required.iter().fold(0, |mask, class| mask | class),
                        required,
                    }
                }
                HirKind::Class(class) => {
                    let classes = match class {
                        Class::Unicode(class) => class.iter().fold(0, |mask, range| {
                            mask | range_classes(range.start() as usize, range.end() as usize)
                        }),
                        Class::Bytes(class) => class.iter().fold(0, |mask, range| {
                            mask | range_classes(
                                usize::from(range.start()),
                                usize::from(range.end()),
                            )
                        }),
                    };
                    Self {
                        first: classes,
                        last: classes,
                        allowed: classes,
                        required: vec![classes],
                    }
                }
                HirKind::Capture(capture) => Self::from_hir(&capture.sub),
                HirKind::Repetition(repetition) => {
                    let mut shape = Self::from_hir(&repetition.sub);
                    if repetition.min == 0 {
                        shape.required.clear();
                    }
                    shape
                }
                HirKind::Concat(parts) => {
                    let mut shape = Self::default();
                    let mut prefix_is_nullable = true;
                    for part in parts {
                        let next = Self::from_hir(part);
                        if prefix_is_nullable {
                            shape.first |= next.first;
                        }
                        if part.properties().minimum_len().is_some_and(|min| min > 0) {
                            prefix_is_nullable = false;
                            shape.last = 0;
                        }
                        shape.last |= next.last;
                        shape.allowed |= next.allowed;
                        shape.required.extend(next.required);
                    }
                    shape
                }
                HirKind::Alternation(parts) => {
                    let mut parts = parts.iter().map(Self::from_hir);
                    let mut shape = parts.next().expect("alternation has branches");
                    for next in parts {
                        shape.first |= next.first;
                        shape.last |= next.last;
                        shape.allowed |= next.allowed;
                        // Only conditions shared by every branch are mandatory.
                        shape.required.retain(|group| next.required.contains(group));
                    }
                    shape
                }
            }
        }
    }

    fn range_classes(start: usize, end: usize) -> usize {
        let mut classes = if end >= 128 { NON_ASCII } else { 0 };
        for &class in &BYTE_CLASSES[start.min(128)..=end.min(127)] {
            classes |= class;
        }
        classes
    }
}

fn pattern_indices(mut mask: u64) -> impl Iterator<Item = usize> {
    std::iter::from_fn(move || {
        if mask == 0 {
            return None;
        }
        let index = mask.trailing_zeros();
        mask &= mask - 1;
        Some(index as usize)
    })
}

fn regex_matches(value: &str, candidates: u64) -> u64 {
    // Most shapes leave only a few candidates. is_match avoids allocating
    // the match set and does not search the rest of the catalogue.
    if candidates.count_ones() <= 3 {
        pattern_indices(candidates)
            .filter(|&index| PATTERN_DEFS[index].regex.is_match(value))
            .fold(0, |mask, index| mask | (1 << index))
    } else {
        REGEX_SET
            .matches(value)
            .iter()
            .fold(0, |mask, index| mask | (1 << index))
            & candidates
    }
}

/// Intermediate match result used during overlap resolution.
struct PatternMatch {
    index: usize,
    def: &'static PatternDef,
    match_count: usize,
    match_percentage: f64,
}

/// Validated match counts and pair intersections. Both are additive across
/// scan partitions. Intersections preserve row overlap and equality of match
/// sets without retaining a bitmap per pattern.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PatternTallies {
    counts: Vec<usize>,
    // Sorted by pair index. Only pairs observed together need storage.
    overlaps: Vec<(usize, usize)>,
}

impl PatternTallies {
    pub(crate) fn record(&mut self, value: &str, parsed_integer: bool, locale: Option<Locale>) {
        self.record_times(value, parsed_integer, locale, 1);
    }

    /// [`Self::record`] for a value that occurs `times` times.
    pub(crate) fn record_times(
        &mut self,
        value: &str,
        parsed_integer: bool,
        locale: Option<Locale>,
        times: usize,
    ) {
        let candidates = prefilter::candidates(value, parsed_integer);
        if candidates == 0 {
            return;
        }
        let mut accepted = 0;
        for index in pattern_indices(regex_matches(value, candidates)) {
            let def = &PATTERN_DEFS[index];
            if !eligible(def, locale) || def.validator.is_some_and(|validate| !validate(value)) {
                continue;
            }
            if self.counts.is_empty() {
                self.counts.resize(PATTERN_COUNT, 0);
            }
            self.counts[index] += times;
            for earlier in pattern_indices(accepted) {
                self.add_overlap(pair_index(earlier, index), times);
            }
            accepted |= 1 << index;
        }
    }

    fn add_overlap(&mut self, pair: usize, count: usize) {
        match self.overlaps.binary_search_by_key(&pair, |&(key, _)| key) {
            Ok(index) => self.overlaps[index].1 += count,
            Err(index) => self.overlaps.insert(index, (pair, count)),
        }
    }

    pub(crate) fn merge(&mut self, other: &Self) {
        if !other.counts.is_empty() {
            self.counts.resize(PATTERN_COUNT, 0);
            for (count, extra) in self.counts.iter_mut().zip(&other.counts) {
                *count += extra;
            }
        }
        for &(pair, count) in &other.overlaps {
            self.add_overlap(pair, count);
        }
    }

    pub(crate) fn heap_bytes(&self) -> usize {
        self.counts.capacity() * size_of::<usize>()
            + self.overlaps.capacity() * size_of::<(usize, usize)>()
    }

    pub(crate) fn sensitive_pattern(&self, n: usize, locale: Option<Locale>) -> Option<String> {
        sensitive_pattern_name(&self.detect(n, locale))
    }

    fn overlap(&self, a: &PatternMatch, b: &PatternMatch) -> usize {
        if a.index == b.index {
            return a.match_count;
        }
        let pair = pair_index(a.index.min(b.index), a.index.max(b.index));
        self.overlaps
            .binary_search_by_key(&pair, |&(key, _)| key)
            .map_or(0, |index| self.overlaps[index].1)
    }
}

/// Index the lower triangle of distinct pairs, with a < b.
fn pair_index(a: usize, b: usize) -> usize {
    b * (b - 1) / 2 + a
}

fn eligible(def: &PatternDef, locale: Option<Locale>) -> bool {
    locale.is_none() || def.locale.is_none() || def.locale == locale
}

/// Compute confidence from structural specificity and the validated match share.
///
/// Formula: `clamp((specificity / 100) × clamp(match_percentage / 50, 0.0, 1.0), 0.0, 1.0)`.
/// Validation is already reflected in match_percentage and is not applied twice.
fn compute_confidence(specificity: u8, match_percentage: f64) -> f64 {
    let base = specificity as f64 / 100.0;
    let match_factor = (match_percentage / 50.0).clamp(0.0, 1.0);
    (base * match_factor).clamp(0.0, 1.0)
}

fn validate_printed_iban(value: &str) -> bool {
    let normalized: String = value.chars().filter(|c| !c.is_whitespace()).collect();
    validators::validate_iban(&normalized.to_ascii_uppercase())
}

fn validate_iso_datetime(value: &str) -> bool {
    crate::value_matches_hint(value, dataprof_core::SemanticHintKind::Temporal)
}

/// Highest-confidence sensitive pattern in `patterns`, using the same
/// predicate as the `sensitive_pattern` finding (#1711).
#[doc(hidden)]
pub fn sensitive_pattern_name(patterns: &[Pattern]) -> Option<String> {
    let mut best: Option<&Pattern> = None;
    for pattern in patterns {
        if pattern.confidence < SENSITIVE_PATTERN_MIN_CONFIDENCE
            || !is_sensitive_pattern(&pattern.category, &pattern.name)
        {
            continue;
        }
        if best.is_none_or(|current| {
            pattern
                .confidence
                .total_cmp(&current.confidence)
                .then_with(|| current.name.cmp(&pattern.name))
                .is_gt()
        }) {
            best = Some(pattern);
        }
    }
    best.map(|pattern| pattern.name.clone())
}

/// List supported pattern detectors in detector order.
///
/// Passing a locale returns universal patterns plus patterns specific to that
/// locale. Parse a user-supplied tag with [`Locale::parse_optional`] so an
/// unrecognised one is rejected rather than narrowing the catalogue to nothing.
pub fn list_patterns(locale: Option<Locale>) -> Vec<PatternMetadata> {
    PATTERN_DEFS
        .iter()
        .filter(|def| match locale {
            None => true,
            Some(locale) => def.locale.is_none() || def.locale == Some(locale),
        })
        .map(|def| PatternMetadata {
            name: def.name.to_string(),
            regex: def.regex.as_str().to_string(),
            category: def.category.clone(),
            locale: def.locale.map(|locale| locale.as_str().to_string()),
            min_threshold: def.min_threshold,
        })
        .collect()
}

/// Detect common data patterns in a column.
///
/// Analyzes string data to identify common patterns like emails, phone numbers,
/// URLs, etc. Uses pre-compiled regex patterns with per-pattern thresholds and
/// specificity-based overlap resolution to reduce false positives.
///
/// # Arguments
/// * `data` - Slice of string values to analyze. Null-like tokens are skipped,
///   so match percentages are shares of the values, as on the streaming engines,
///   whose samples never hold a null.
/// * `locale` - Optional locale (e.g. [`Locale::It`]). When set, other locales'
///   patterns are never evaluated, so they cannot suppress this locale's own
///   patterns, which receive a confidence boost. Without a locale, patterns of
///   different locales in the same category never suppress each other: a
///   five-digit column is reported as every postcode it could be, each with a
///   confidence penalty divided among the locales matching the same rows.
///
/// # Returns
/// Vector of detected patterns sorted by confidence descending, after overlap
/// suppression among eligible patterns. Counts and percentages include only
/// values accepted by the semantic validator, when one exists.
/// How many of `data` [`detect_patterns`] reads: the values that are not
/// null-like once trimmed, the denominator of every `match_percentage`. A
/// profile reports the same count over every value read as
/// `pattern_values_checked`, from [`LexicalTally::values_checked`](crate::LexicalTally::values_checked).
pub fn pattern_value_count(data: &[String]) -> usize {
    pattern_value_count_with_matcher(data, &ColumnNullMatcher::default())
}

/// [`pattern_value_count`] honouring `matcher`.
#[doc(hidden)]
pub fn pattern_value_count_with_matcher(data: &[String], matcher: &ColumnNullMatcher) -> usize {
    data.iter()
        .filter(|value| !matcher.is_text_null(value))
        .count()
}

pub fn detect_patterns(data: &[String], locale: Option<Locale>) -> Vec<Pattern> {
    detect_patterns_with_matcher(data, locale, &ColumnNullMatcher::default())
}

/// [`detect_patterns`] honouring `matcher`.
#[doc(hidden)]
pub fn detect_patterns_with_matcher(
    data: &[String],
    locale: Option<Locale>,
    matcher: &ColumnNullMatcher,
) -> Vec<Pattern> {
    let mut tallies = PatternTallies::default();
    let mut n = 0;
    for value in data
        .iter()
        .filter(|s| !matcher.is_text_null(s))
        .map(|s| s.trim())
    {
        tallies.record(value, false, locale);
        n += 1;
    }
    tallies.detect(n, locale)
}

impl PatternTallies {
    pub(crate) fn detect(&self, n: usize, locale: Option<Locale>) -> Vec<Pattern> {
        if n == 0 || self.counts.is_empty() {
            return Vec::new();
        }
        let mut candidates = Vec::new();
        for (index, (def, &count)) in PATTERN_DEFS.iter().zip(&self.counts).enumerate() {
            if !eligible(def, locale) {
                continue;
            }
            let percentage = count as f64 / n as f64 * 100.0;
            if percentage > def.min_threshold {
                candidates.push(PatternMatch {
                    index,
                    def,
                    match_count: count,
                    match_percentage: percentage,
                });
            }
        }
        let mut suppressed = vec![false; candidates.len()];
        let mut indices: Vec<usize> = (0..candidates.len()).collect();
        indices.sort_by_key(|&i| std::cmp::Reverse(candidates[i].def.specificity));
        for (position, &a) in indices.iter().enumerate() {
            if suppressed[a] {
                continue;
            }
            for &b in &indices[position + 1..] {
                if suppressed[b] || candidates[a].def.specificity <= candidates[b].def.specificity {
                    continue;
                }
                // An unspecified locale cannot disambiguate another locale's
                // interpretation of the same category, such as five-digit postcodes.
                if locale.is_none()
                    && candidates[a].def.locale.is_some()
                    && candidates[b].def.locale.is_some()
                    && candidates[a].def.locale != candidates[b].def.locale
                    && candidates[a].def.category == candidates[b].def.category
                {
                    continue;
                }
                let overlap = self.overlap(&candidates[a], &candidates[b]);
                // Positive per-pattern thresholds guarantee a nonzero denominator.
                if overlap as f64 / candidates[b].match_count as f64 >= 0.8 {
                    suppressed[b] = true;
                }
            }
        }
        let mut results = Vec::new();
        for (index, pm) in candidates.iter().enumerate() {
            if suppressed[index] {
                continue;
            }
            let mut confidence = compute_confidence(pm.def.specificity, pm.match_percentage);
            if locale.is_some() && pm.def.locale == locale {
                confidence = (confidence * 1.2).min(1.0);
                if pm.match_percentage >= 80.0 {
                    confidence = confidence.max(0.5);
                }
            } else if locale.is_none() && pm.def.locale.is_some() {
                let locales = candidates
                    .iter()
                    .enumerate()
                    .filter(|(other_index, other)| {
                        !suppressed[*other_index]
                            && other.def.locale.is_some()
                            && other.def.category == pm.def.category
                            && other.match_count == pm.match_count
                            && self.overlap(other, pm) == pm.match_count
                    })
                    .filter_map(|(_, other)| other.def.locale)
                    .collect::<std::collections::HashSet<_>>()
                    .len();
                // This unsuppressed candidate itself supplies at least one locale.
                confidence *= 0.75 / locales as f64;
            }
            results.push(Pattern::new(
                pm.def.name,
                pm.def.regex.as_str(),
                pm.match_count,
                pm.match_percentage,
                pm.def.category.clone(),
                confidence,
            ));
        }
        results.sort_by(|a, b| b.confidence.total_cmp(&a.confidence));
        results
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---- Pattern detection tests ----

    #[test]
    fn test_detect_email_pattern() {
        let data = vec![
            "user@example.com".to_string(),
            "admin@test.org".to_string(),
            "contact@company.com".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "Email");
        assert_eq!(patterns[0].match_count, 3);
        assert_eq!(patterns[0].match_percentage, 100.0);
        assert_eq!(patterns[0].category, PatternCategory::Contact);
        assert!(patterns[0].confidence > 0.0);
    }

    #[test]
    fn test_detect_us_phone_pattern() {
        // Valid NANP numbers in the fictional 555-01XX range. `555-123-4567`,
        // the usual fake, is not one: its exchange starts with 1.
        let data = vec![
            "(212) 555-0123".to_string(),
            "212-555-0147".to_string(),
            "2125550188".to_string(),
            "+1 212 555 0199".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "Phone (US)");
        assert_eq!(patterns[0].category, PatternCategory::Contact);
        // Confident enough for the sensitive-pattern finding without a locale.
        assert!(patterns[0].confidence >= 0.5, "{}", patterns[0].confidence);
    }

    /// #812: ten-digit integers matched the phone regex, and a
    /// locale-specific pattern at 0.525 confidence cleared the 0.5 bar for the
    /// sensitive-pattern finding. The NANP validator takes them below it.
    #[test]
    fn ten_digit_integers_are_not_confident_us_phone_numbers() {
        let columns: [(&str, Vec<String>); 4] = [
            (
                "sequential ids",
                (2_000_000_000u64..2_000_000_060)
                    .map(|n| n.to_string())
                    .collect(),
            ),
            (
                "ids starting with 1",
                (1_100_000_000u64..1_100_000_060)
                    .map(|n| n.to_string())
                    .collect(),
            ),
            (
                "epoch seconds",
                (0..60u64)
                    .map(|i| (1_705_312_200 + i * 86_400).to_string())
                    .collect(),
            ),
            (
                // A deterministic spread over the whole ten-digit range, of
                // which about two thirds pass NANP by chance.
                "spread ids",
                (0..60u64)
                    .map(|i| (1_000_000_000 + i * 150_000_017).to_string())
                    .collect(),
            ),
        ];
        for (label, values) in columns {
            let phone = detect_patterns(&values, None)
                .into_iter()
                .find(|pattern| pattern.name == "Phone (US)");
            let confidence = phone.map_or(0.0, |pattern| pattern.confidence);
            assert!(confidence < 0.5, "{label}: Phone (US) at {confidence}");
        }
    }

    /// #923: each separator was optional on its own, so one dot was enough
    /// and float columns were reported as phone numbers.
    #[test]
    fn us_phone_separators_are_all_or_nothing() {
        let phone = &PATTERN_DEFS
            .iter()
            .find(|def| def.name == "Phone (US)")
            .expect("Phone (US) is defined")
            .regex;
        for valid in [
            "212.555.0123",
            "(212) 555-0123",
            "(212)555-0123",
            "(212) 5550123",
            "212 555 0123",
            "2125550123",
            "12125550123",
            "+1 2125550123",
            "1.212.555.0123",
            "+1 (212) 555-0123",
        ] {
            assert!(phone.is_match(valid), "{valid}");
        }
        for invalid in [
            "301.4567891",
            "212555.0123",
            "1.2125550123",
            "-2125550123",
            ".2125550123",
            "+2125550123",
            "212-5550123",
            "(2125550123",
            "212)5550123",
        ] {
            assert!(!phone.is_match(invalid), "{invalid}");
        }
    }

    #[test]
    fn test_detect_url_pattern() {
        let data = vec![
            "https://example.com".to_string(),
            "http://test.org/path".to_string(),
            "https://github.com/user/repo".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "URL");
        assert_eq!(patterns[0].match_percentage, 100.0);
        assert_eq!(patterns[0].category, PatternCategory::Network);
    }

    #[test]
    fn test_detect_uuid_pattern() {
        let data = vec![
            "550e8400-e29b-41d4-a716-446655440000".to_string(),
            "6ba7b810-9dad-11d1-80b4-00c04fd430c8".to_string(),
            "123e4567-e89b-12d3-a456-426614174000".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "UUID");
        assert_eq!(patterns[0].category, PatternCategory::Identifier);
    }

    #[test]
    fn test_detect_no_patterns() {
        let data = vec![
            "random text".to_string(),
            "some string".to_string(),
            "no pattern".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 0);
    }

    #[test]
    fn test_detect_mixed_data() {
        let data = vec![
            "user@example.com".to_string(),
            "random text".to_string(),
            "admin@test.org".to_string(),
            "more text".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        // 50% emails should be detected (threshold 3%)
        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "Email");
        assert_eq!(patterns[0].match_count, 2);
        assert_eq!(patterns[0].match_percentage, 50.0);
    }

    #[test]
    fn test_email_threshold_at_3_percent() {
        // 1 out of 40 = 2.5% - should NOT be detected (Email threshold = 3%)
        let mut data = vec!["user@example.com".to_string()];
        for _ in 0..39 {
            data.push("random text".to_string());
        }
        let patterns = detect_patterns(&data, None);
        assert_eq!(patterns.len(), 0);
    }

    #[test]
    fn test_email_threshold_above_3_percent() {
        // 2 out of 20 = 10% - should be detected (Email threshold = 3%)
        let mut data = vec!["user@example.com".to_string(), "admin@test.org".to_string()];
        for _ in 0..18 {
            data.push("random text".to_string());
        }
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].match_percentage, 10.0);
    }

    #[test]
    fn test_empty_data() {
        let data: Vec<String> = vec![];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 0);
    }

    #[test]
    fn test_all_empty_strings() {
        let data = vec!["".to_string(), "".to_string(), "".to_string()];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 0);
    }

    #[test]
    fn test_whitespace_handling() {
        let data = vec![
            " user@example.com ".to_string(),
            "  admin@test.org".to_string(),
            "contact@company.com  ".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "Email");
        assert_eq!(patterns[0].match_count, 3);
    }

    #[test]
    fn test_whitespace_only_strings() {
        let data = vec!["  ".to_string(), "\t".to_string(), " \n ".to_string()];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 0);
    }

    #[test]
    fn test_detect_ipv4_pattern() {
        let data = vec![
            "192.168.1.1".to_string(),
            "10.0.0.1".to_string(),
            "255.255.255.0".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "IPv4");
        assert_eq!(patterns[0].match_count, 3);
        assert_eq!(patterns[0].match_percentage, 100.0);
        assert_eq!(patterns[0].category, PatternCategory::Network);
    }

    #[test]
    fn test_detect_ipv6_pattern() {
        let data = vec![
            "2001:0db8:85a3:0000:0000:8a2e:0370:7334".to_string(),
            "fe80:0000:0000:0000:0204:61ff:fe9d:f156".to_string(),
            "2001:0db8:0001:0000:0000:0ab9:C0A8:0102".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "IPv6");
        assert_eq!(patterns[0].category, PatternCategory::Network);
    }

    #[test]
    fn test_detect_mac_address_pattern() {
        let data = vec![
            "00:1B:44:11:3A:B7".to_string(),
            "A0-B1-C2-D3-E4-F5".to_string(),
            "aa:bb:cc:dd:ee:ff".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "MAC Address");
        assert_eq!(patterns[0].category, PatternCategory::Network);
    }

    #[test]
    fn test_detect_coordinates_pattern() {
        let data = vec![
            "41.9028, 12.4964".to_string(),   // Rome
            "40.7128,-74.0060".to_string(),   // New York
            "-33.8688, 151.2093".to_string(), // Sydney
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "Geographic Coordinates");
        assert_eq!(patterns[0].category, PatternCategory::Geographic);
    }

    #[test]
    fn test_decimal_comma_numbers_are_not_coordinates() {
        let data = vec![
            "1.234,56".to_string(),
            "2.345,67".to_string(),
            "3.456,78".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert!(
            patterns
                .iter()
                .all(|pattern| pattern.name != "Geographic Coordinates"),
            "locale-formatted decimal values must not be detected as coordinates"
        );
    }

    #[test]
    fn test_detect_iban_pattern() {
        let data = vec![
            "IT60X0542811101000000123456".to_string(),
            "GB82WEST12345698765432".to_string(),
            "DE89370400440532013000".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "IBAN");
        assert_eq!(patterns[0].category, PatternCategory::Financial);
    }

    #[test]
    fn test_detect_codice_fiscale_pattern() {
        let data = vec![
            "RSSMRA85M01H501Q".to_string(),
            "BNCGVN90A01F205O".to_string(),
            "VRDLCU75D15L219V".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "Codice Fiscale (IT)");
        assert_eq!(patterns[0].category, PatternCategory::Identifier);
    }

    #[test]
    fn test_detect_piva_pattern() {
        // Valid identifiers at 100% — well above the 25% threshold.
        let data = vec![
            "12345678903".to_string(),
            "00000000000".to_string(),
            "12345678903".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert!(!patterns.is_empty());
        assert!(patterns.iter().any(|p| p.name == "P.IVA (IT)"));
    }

    #[test]
    fn test_piva_below_threshold() {
        // P.IVA threshold is 25%. 4 out of 20 = 20% — should NOT be detected.
        let mut data = vec!["12345678903".to_string(); 4];
        for _ in 0..16 {
            data.push("random text".to_string());
        }
        let patterns = detect_patterns(&data, Some(Locale::It));
        assert!(!patterns.iter().any(|p| p.name == "P.IVA (IT)"));
    }

    #[test]
    fn test_piva_above_threshold() {
        // 6 out of 20 = 30% — above 25% threshold
        let mut data = vec!["12345678903".to_string(); 6];
        for _ in 0..14 {
            data.push("random text".to_string());
        }
        let patterns = detect_patterns(&data, Some(Locale::It));
        assert!(patterns.iter().any(|p| p.name == "P.IVA (IT)"));
    }

    #[test]
    fn test_detect_cap_pattern() {
        let data = vec![
            "00118".to_string(),
            "20121".to_string(),
            "10100".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        // Both CAP and ZIP have specificity 35 (equal), so neither suppresses the other
        assert!(!patterns.is_empty());
        assert!(
            patterns
                .iter()
                .any(|p| p.name == "CAP (IT)" || p.name == "ZIP Code (US)")
        );
    }

    #[test]
    fn test_detect_zip_code_pattern() {
        let data = vec![
            "12345".to_string(),
            "90210-1234".to_string(),
            "10001".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert!(!patterns.is_empty());
        // ZIP Code (US) should match — the extended format (90210-1234) only matches ZIP, not CAP
        assert!(patterns.iter().any(|p| p.name == "ZIP Code (US)"));
    }

    #[test]
    fn test_detect_unix_file_path_pattern() {
        let data = vec![
            "/home/user/documents".to_string(),
            "/var/log/system.log".to_string(),
            "/etc/config/app.conf".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "File Path (Unix)");
        assert_eq!(patterns[0].category, PatternCategory::FilePath);
    }

    #[test]
    fn test_detect_windows_file_path_pattern() {
        let data = vec![
            "C:\\Users\\Admin\\Documents".to_string(),
            "D:\\Projects\\myapp\\src".to_string(),
            "E:\\Data\\file.txt".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "File Path (Windows)");
        assert_eq!(patterns[0].category, PatternCategory::FilePath);
    }

    // ---- Overlap suppression tests ----

    #[test]
    fn test_overlap_suppression_high_specificity_wins() {
        // All data matches both IPv4 (specificity 65) and could match a broad
        // pattern. The more-specific pattern should survive.
        let data = vec![
            "192.168.1.1".to_string(),
            "10.0.0.1".to_string(),
            "172.16.0.1".to_string(),
        ];
        let patterns = detect_patterns(&data, None);
        assert_eq!(patterns.len(), 1);
        assert_eq!(patterns[0].name, "IPv4");
    }

    #[test]
    fn test_equal_specificity_no_suppression() {
        // CAP (IT) and ZIP Code (US) both have specificity 35.
        // Pure 5-digit data retains both as inspectable candidates, but the
        // cross-locale ambiguity keeps either from becoming a confident claim.
        let data: Vec<String> = (10000..10020).map(|n| n.to_string()).collect();
        let patterns = detect_patterns(&data, None);
        let cap = patterns.iter().find(|p| p.name == "CAP (IT)");
        let zip = patterns.iter().find(|p| p.name == "ZIP Code (US)");
        assert!(cap.is_some() && zip.is_some());
        for pattern in [cap.unwrap(), zip.unwrap()] {
            assert!((pattern.confidence - 0.35 * 0.75 / 4.0).abs() < 1e-12);
        }
    }

    // ---- Confidence scoring tests ----

    #[test]
    fn test_confidence_increases_with_match_rate() {
        // Higher match rate → higher confidence for the same pattern
        let data_low: Vec<String> = {
            let mut d: Vec<String> = (0..3).map(|_| "user@example.com".to_string()).collect();
            for _ in 0..27 {
                d.push("random text".to_string());
            }
            d
        };
        let data_high = vec![
            "user@example.com".to_string(),
            "admin@test.org".to_string(),
            "hello@world.com".to_string(),
        ];

        let p_low = detect_patterns(&data_low, None);
        let p_high = detect_patterns(&data_high, None);

        assert_eq!(p_low.len(), 1);
        assert_eq!(p_high.len(), 1);
        assert!(
            p_high[0].confidence >= p_low[0].confidence,
            "100% match should have >= confidence than 10% match"
        );
    }

    #[test]
    fn test_confidence_sorted_descending() {
        // Mix different pattern types — results should be sorted by confidence
        let mut data = vec![
            "user@example.com".to_string(),
            "admin@test.org".to_string(),
            "/home/user/docs".to_string(),
            "/var/log/app.log".to_string(),
            "/etc/hosts".to_string(),
            "random text".to_string(),
        ];
        // Add more file paths to ensure it passes the 10% threshold
        for _ in 0..10 {
            data.push("/usr/local/bin/tool".to_string());
        }
        let patterns = detect_patterns(&data, None);

        for w in patterns.windows(2) {
            assert!(
                w[0].confidence >= w[1].confidence,
                "Patterns should be sorted by confidence descending: {} ({}) vs {} ({})",
                w[0].name,
                w[0].confidence,
                w[1].name,
                w[1].confidence
            );
        }
    }

    #[test]
    fn test_confidence_range() {
        let data = vec![
            "user@example.com".to_string(),
            "admin@test.org".to_string(),
            "hello@world.com".to_string(),
        ];
        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert!(patterns[0].confidence > 0.0 && patterns[0].confidence <= 1.0);
    }

    #[test]
    fn test_confidence_stays_low_for_singleton_like_matches() {
        let mut data = vec!["user@example.com".to_string()];
        for _ in 0..29 {
            data.push("random text".to_string());
        }

        let patterns = detect_patterns(&data, None);

        assert_eq!(patterns.len(), 1);
        assert!(
            patterns[0].confidence < 0.1,
            "singleton-like matches should not look highly confident"
        );
    }

    // ---- Validator integration tests ----

    #[test]
    fn test_validator_reduces_confidence_for_invalid_ibans() {
        // Mix of valid and invalid IBANs — all match the regex, but validator
        // pass rate < 1.0 should reduce confidence compared to all-valid.
        let all_valid = vec![
            "GB82WEST12345698765432".to_string(),
            "DE89370400440532013000".to_string(),
            "FR7630006000011234567890189".to_string(),
        ];
        let mixed = vec![
            "GB82WEST12345698765432".to_string(),      // Valid
            "DE89370400440532013001".to_string(),      // Invalid checksum
            "FR7630006000011234567890180".to_string(), // Invalid checksum
        ];

        let p_valid = detect_patterns(&all_valid, None);
        let p_mixed = detect_patterns(&mixed, None);

        assert_eq!(p_valid.len(), 1);
        assert_eq!(p_mixed.len(), 1);
        assert_eq!(p_valid[0].name, "IBAN");
        assert_eq!(p_mixed[0].name, "IBAN");
        assert!(
            p_valid[0].confidence > p_mixed[0].confidence,
            "All-valid IBANs ({:.3}) should have higher confidence than mixed ({:.3})",
            p_valid[0].confidence,
            p_mixed[0].confidence,
        );
    }

    #[test]
    fn test_validator_cap_filters_out_of_range() {
        // All match ^\d{5}$ but some are outside CAP range (00010-98168)
        // Rejected values do not contribute to the validated match share.
        let valid_caps = vec![
            "00118".to_string(), // Roma
            "20121".to_string(), // Milano
            "80100".to_string(), // Napoli
        ];
        let invalid_caps = vec![
            "99999".to_string(), // Out of range
            "99998".to_string(), // Out of range
            "99997".to_string(), // Out of range
        ];

        let p_valid = detect_patterns(&valid_caps, None);
        let p_invalid = detect_patterns(&invalid_caps, None);

        let cap_valid = p_valid.iter().find(|p| p.name == "CAP (IT)");
        let cap_invalid = p_invalid.iter().find(|p| p.name == "CAP (IT)");

        assert!(cap_valid.is_some(), "Valid CAPs should be detected");
        assert!(
            cap_invalid.is_none(),
            "CAP must be absent when its validator rejects every match"
        );
    }

    #[test]
    fn test_validator_piva_check_digit() {
        // Valid P.IVA: 12345678903 (computed check digit)
        // Invalid: 12345678901 (wrong check digit)
        let valid = vec![
            "12345678903".to_string(),
            "12345678903".to_string(),
            "12345678903".to_string(),
            "00000000000".to_string(),
        ];
        let invalid = vec![
            "12345678901".to_string(),
            "12345678902".to_string(),
            "99999999999".to_string(),
            "11111111111".to_string(),
        ];

        let p_valid = detect_patterns(&valid, None);
        let p_invalid = detect_patterns(&invalid, None);

        let piva_valid = p_valid.iter().find(|p| p.name == "P.IVA (IT)");
        let piva_invalid = p_invalid.iter().find(|p| p.name == "P.IVA (IT)");

        assert!(piva_valid.is_some(), "Valid P.IVA should be detected");
        assert!(
            piva_invalid.is_none(),
            "P.IVA must be absent when every check digit is invalid"
        );
    }

    // ---- Phase 3 pattern tests ----

    #[test]
    fn test_detect_credit_card_pattern() {
        let data = vec![
            "4532015112830366".to_string(),
            "5425233430109903".to_string(),
            "4111111111111111".to_string(),
        ];
        let patterns = detect_patterns(&data, None);
        assert!(patterns.iter().any(|p| p.name == "Credit Card"));
    }

    #[test]
    fn test_detect_ssn_pattern() {
        let data = vec![
            "123-45-6789".to_string(),
            "234-56-7890".to_string(),
            "345-67-8901".to_string(),
        ];
        let patterns = detect_patterns(&data, None);
        assert!(patterns.iter().any(|p| p.name == "SSN (US)"));
    }

    #[test]
    fn test_detect_uk_postcode_pattern() {
        let data = vec![
            "SW1A 1AA".to_string(),
            "EC1A 1BB".to_string(),
            "W1J 7NT".to_string(),
        ];
        let patterns = detect_patterns(&data, None);
        assert!(patterns.iter().any(|p| p.name == "UK Postcode"));
    }

    #[test]
    fn test_detect_canadian_postal_pattern() {
        let data = vec![
            "K1A 0B1".to_string(),
            "V6B 3K9".to_string(),
            "M5V 2T6".to_string(),
        ];
        let patterns = detect_patterns(&data, None);
        assert!(patterns.iter().any(|p| p.name == "Canadian Postal Code"));
    }

    #[test]
    fn test_detect_hex_color_pattern() {
        let data = vec![
            "#FF5733".to_string(),
            "#00FF00".to_string(),
            "#0A0B0C".to_string(),
        ];
        let patterns = detect_patterns(&data, None);
        assert!(patterns.iter().any(|p| p.name == "Hex Color"));
    }

    #[test]
    fn test_detect_swift_bic_pattern() {
        let data = vec![
            "DEUTDEFF".to_string(),
            "BNPAFRPP".to_string(),
            "CHASUS33".to_string(),
            "UNCRITMMXXX".to_string(),
            "CBRZXKPR".to_string(),
        ];
        let patterns = detect_patterns(&data, None);
        assert!(patterns.iter().any(|p| p.name == "SWIFT/BIC"));
    }

    #[test]
    fn uppercase_country_names_without_valid_bic_country_are_not_swift_bic() {
        let data: Vec<String> = ["COLOMBIA", "MALAYSIA", "CAMBODIA", "HONDURAS"]
            .into_iter()
            .map(String::from)
            .collect();
        let patterns = detect_patterns(&data, None);
        assert!(
            patterns.iter().all(|p| p.name != "SWIFT/BIC"),
            "unexpected SWIFT/BIC pattern: {patterns:?}"
        );
    }

    #[test]
    fn test_detect_percentage_pattern() {
        let data = vec!["12.5%".to_string(), "99%".to_string(), "0.1%".to_string()];
        let patterns = detect_patterns(&data, None);
        assert!(patterns.iter().any(|p| p.name == "Percentage"));
    }

    #[test]
    fn test_detect_currency_pattern() {
        let data = vec![
            "$1,234.56".to_string(),
            "$99.99".to_string(),
            "$1,000".to_string(),
        ];
        let patterns = detect_patterns(&data, None);
        assert!(patterns.iter().any(|p| p.name == "Currency"));
    }

    #[test]
    fn test_detect_scientific_notation_pattern() {
        let data = vec![
            "1.23e+04".to_string(),
            "5.67E-03".to_string(),
            "-9.81e+00".to_string(),
        ];
        let patterns = detect_patterns(&data, None);
        assert!(patterns.iter().any(|p| p.name == "Scientific Notation"));
    }

    #[test]
    fn test_detect_ipv6_compressed() {
        // Phase 3 fix: IPv6 with :: compression should now be detected
        let data = vec![
            "::1".to_string(),
            "fe80::1".to_string(),
            "2001:db8::1".to_string(),
        ];
        let patterns = detect_patterns(&data, None);
        assert!(
            patterns.iter().any(|p| p.name == "IPv6"),
            "Compressed IPv6 addresses should be detected"
        );
    }

    #[test]
    fn test_detect_date_iso_pattern() {
        let data = vec![
            "2024-01-15".to_string(),
            "2023-12-25".to_string(),
            "2022-06-01".to_string(),
        ];
        let patterns = detect_patterns(&data, None);
        assert!(patterns.iter().any(|p| p.name == "Date (ISO)"));
    }

    #[test]
    fn test_pattern_defs_compiled() {
        assert_eq!(PATTERN_DEFS.len(), 35);
    }

    #[test]
    fn test_list_patterns_returns_all_metadata() {
        let patterns = list_patterns(None);
        assert_eq!(patterns.len(), 35);

        let email = &patterns[0];
        assert_eq!(email.name, "Email");
        assert_eq!(
            email.regex,
            r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"
        );
        assert_eq!(email.category, PatternCategory::Contact);
        assert_eq!(email.locale, None);
        assert_eq!(email.min_threshold, 3.0);
    }

    #[test]
    fn test_list_patterns_preserves_detector_order() {
        let metadata_names: Vec<String> = list_patterns(None)
            .into_iter()
            .map(|pattern| pattern.name)
            .collect();
        let detector_names: Vec<String> = PATTERN_DEFS
            .iter()
            .map(|def| def.name.to_string())
            .collect();

        assert_eq!(metadata_names, detector_names);
    }

    #[test]
    fn test_list_patterns_filters_locale_case_insensitive() {
        let locale = Locale::parse_optional(Some("it")).expect("'it' is a supported spelling");
        let patterns = list_patterns(locale);

        assert!(patterns.iter().any(|pattern| pattern.name == "Email"));
        assert!(patterns.iter().any(|pattern| pattern.name == "Phone (IT)"));
        assert!(patterns.iter().all(|pattern| {
            pattern
                .locale
                .as_deref()
                .is_none_or(|locale| locale == "IT")
        }));
        assert!(!patterns.iter().any(|pattern| pattern.name == "Phone (US)"));
    }

    // ---- RegexSet tests ----

    #[test]
    fn test_regex_set_matches_all_patterns() {
        // Ensure the RegexSet has the same number of patterns as PATTERN_DEFS
        assert_eq!(REGEX_SET.len(), PATTERN_DEFS.len());
    }

    #[test]
    fn test_regex_set_prefilter_matches_individual() {
        // Verify RegexSet matches agree with individual regex matches
        for value in REGEX_FIXTURES {
            let set_matches: Vec<usize> = REGEX_SET.matches(value).iter().collect();
            for (idx, def) in PATTERN_DEFS.iter().enumerate() {
                let individual = def.regex.is_match(value);
                let in_set = set_matches.contains(&idx);
                assert_eq!(
                    individual, in_set,
                    "Mismatch for pattern '{}' on value '{}': individual={}, set={}",
                    def.name, value, individual, in_set
                );
            }
        }
    }

    const REGEX_FIXTURES: &[&str] = &[
        "user@example.com",
        "192.168.1.1",
        "2001:db8::1",
        "IT60X0542811101000000123456",
        "RSSMRA85M01H501Q",
        "12345",
        "hello world",
        "4111111111111111",
        "$1,234.56",
    ];

    #[test]
    fn byte_prefilter_preserves_every_builtin_regex_match() {
        use rand::{SeedableRng, rngs::SmallRng};

        fn check(value: &str) {
            let expected = PATTERN_DEFS
                .iter()
                .enumerate()
                .filter(|(_, def)| def.regex.is_match(value))
                .fold(0, |mask, (index, _)| mask | (1 << index));
            let parsed_integer = crate::analysis::inference::is_integer_token(value);
            for integer in [false, parsed_integer] {
                let candidates = prefilter::candidates(value, integer);
                let missing: Vec<_> = pattern_indices(expected & !candidates)
                    .map(|index| PATTERN_DEFS[index].name)
                    .collect();
                assert!(
                    missing.is_empty(),
                    "prefilter rejected {value:?} for {missing:?}"
                );
                assert_eq!(regex_matches(value, candidates), expected, "{value:?}");
            }
        }

        for value in REGEX_FIXTURES.iter().copied().chain([
            "",
            "+12125550123",
            "+39.031123456",
            "+3901.12345",
            "0039031.123456",
            "0000000000000000000002125550147",
            "+18446744073709551615",
            "-9223372036854775808",
            "١٢٣٤٥",
            "１２３４５-１２３４",
            "２０２４-０３-１５",
            "212\u{202f}555\u{a0}0123",
            "€\u{2009}１２.３４",
            "/資料/\nfile",
            r"C:\資料\file",
            "https://配置.example",
        ]) {
            check(value);
        }
        for len in [63, 64, 65, 66, 256] {
            check(&format!(
                "{}@example.com",
                "a".repeat(len - "@example.com".len())
            ));
        }
        for value in ["7", "42", "12.75", "true", "a plain name"] {
            assert_eq!(prefilter::candidates(value, false), 0, "{value:?}");
        }

        let mut rng = SmallRng::seed_from_u64(788);
        // Generate matches from every regex so narrow formats such as UUIDs
        // or postcodes get positive coverage too. Check every generated value
        // against the full catalogue, since a value can match several regexes.
        for def in PATTERN_DEFS.iter() {
            let hir = regex_syntax::parse(def.regex.as_str()).unwrap();
            for _ in 0..64 {
                let mut bytes = Vec::new();
                generate_regex_value(&hir, &mut rng, &mut bytes);
                let value = String::from_utf8(bytes).unwrap();
                assert!(def.regex.is_match(&value), "{}: {value:?}", def.name);
                check(&value);
                check(&format!("{value}\n"));
                check(&format!("~{value}"));
            }
        }
    }

    fn generate_regex_value(
        hir: &regex_syntax::hir::Hir,
        rng: &mut impl rand::Rng,
        out: &mut Vec<u8>,
    ) {
        use regex_syntax::hir::{Class, HirKind};

        match hir.kind() {
            HirKind::Empty | HirKind::Look(_) => {}
            HirKind::Literal(literal) => out.extend_from_slice(&literal.0),
            HirKind::Class(Class::Unicode(class)) => {
                let range = &class.ranges()[rng.random_range(0..class.ranges().len())];
                let point = rng.random_range(range.start() as u32..=range.end() as u32);
                let ch = char::from_u32(point).unwrap_or(range.start());
                out.extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
            }
            HirKind::Class(Class::Bytes(class)) => {
                let range = &class.ranges()[rng.random_range(0..class.ranges().len())];
                out.push(rng.random_range(range.start()..=range.end()));
            }
            HirKind::Capture(capture) => generate_regex_value(&capture.sub, rng, out),
            HirKind::Repetition(repetition) => {
                let max = repetition.max.unwrap_or(repetition.min + 4);
                for _ in 0..rng.random_range(repetition.min..=max) {
                    generate_regex_value(&repetition.sub, rng, out);
                }
            }
            HirKind::Concat(parts) => {
                for part in parts {
                    generate_regex_value(part, rng, out);
                }
            }
            HirKind::Alternation(parts) => {
                let part = &parts[rng.random_range(0..parts.len())];
                generate_regex_value(part, rng, out);
            }
        }
    }

    // ---- Locale tests ----

    #[test]
    fn test_locale_it_boosts_cap_confidence() {
        let data: Vec<String> = (20100..=20200).map(|n| format!("{:05}", n)).collect();
        let without_locale = detect_patterns(&data, None);
        let with_locale = detect_patterns(&data, Some(Locale::It));

        let cap_no_locale = without_locale.iter().find(|p| p.name == "CAP (IT)");
        let cap_it_locale = with_locale.iter().find(|p| p.name == "CAP (IT)");

        assert!(
            cap_no_locale.is_some(),
            "CAP should be detected without locale"
        );
        assert!(
            cap_it_locale.is_some(),
            "CAP should be detected with IT locale"
        );
        assert!(
            cap_it_locale.unwrap().confidence > cap_no_locale.unwrap().confidence,
            "IT locale should boost CAP confidence"
        );
    }

    #[test]
    fn test_locale_us_suppresses_non_matching_low_match_rate() {
        // With US locale, low-confidence IT patterns should be suppressed
        // when match rate is not overwhelmingly high
        let mut data: Vec<String> = (20100..=20130).map(|n| format!("{:05}", n)).collect();
        // Add non-matching rows to bring match percentage below 80%
        for i in 0..100 {
            data.push(format!("text_{}", i));
        }
        let with_us = detect_patterns(&data, Some(Locale::Us));

        // CAP (IT) has low specificity (35) and locale=IT.
        // With US locale and low match rate, it should be suppressed
        let cap_us = with_us.iter().find(|p| p.name == "CAP (IT)");
        assert!(
            cap_us.is_none(),
            "CAP (IT) should be suppressed with US locale when match rate is low"
        );
    }

    #[test]
    fn test_explicit_locale_suppresses_non_matching_even_at_high_match_rate() {
        let data: Vec<String> = (20100..=20200).map(|n| format!("{:05}", n)).collect();
        let with_us = detect_patterns(&data, Some(Locale::Us));

        let cap_us = with_us.iter().find(|p| p.name == "CAP (IT)");
        assert!(
            cap_us.is_none(),
            "an explicit US locale must suppress CAP even at a 100% regex match"
        );
        let zip_us = with_us
            .iter()
            .find(|p| p.name == "ZIP Code (US)")
            .expect("the matching US pattern should remain");
        assert!(zip_us.confidence >= 0.5);
    }

    #[test]
    fn test_every_spelling_of_a_locale_detects_alike() {
        let data: Vec<String> = (20100..=20200).map(|n| format!("{:05}", n)).collect();
        let reference = detect_patterns(&data, Some(Locale::It));
        let reference_cap = reference
            .iter()
            .find(|p| p.name == "CAP (IT)")
            .expect("the IT locale should detect CAP");

        for tag in ["IT", "it", "ITA", "it-IT", "it_IT"] {
            let locale = Locale::parse_optional(Some(tag))
                .unwrap_or_else(|error| panic!("tag {tag:?} was rejected: {error}"));
            let detected = detect_patterns(&data, locale);
            let cap = detected
                .iter()
                .find(|p| p.name == "CAP (IT)")
                .unwrap_or_else(|| panic!("tag {tag:?} should detect CAP"));
            assert_eq!(cap.confidence, reference_cap.confidence, "tag {tag:?}");
            assert!(detected.iter().all(|p| p.name != "ZIP Code (US)"));
        }
    }

    #[test]
    fn test_every_supported_locale_has_patterns() {
        // A locale that selects nothing would reproduce the silent narrowing
        // that accepting unrecognised tags used to cause.
        for locale in Locale::all() {
            let specific = list_patterns(Some(locale))
                .into_iter()
                .filter(|pattern| pattern.locale.as_deref() == Some(locale.as_str()))
                .count();
            assert!(specific > 0, "{locale} has no patterns in the catalogue");
        }
    }

    #[test]
    fn test_locale_none_keeps_ambiguous_evidence_below_summary_threshold() {
        let data: Vec<String> = (10001..=10050).map(|n| format!("{}", n)).collect();
        let patterns = detect_patterns(&data, None);

        let locale_candidates: Vec<&Pattern> = patterns
            .iter()
            .filter(|p| p.name == "CAP (IT)" || p.name == "ZIP Code (US)")
            .collect();
        assert_eq!(locale_candidates.len(), 2);
        assert!(
            locale_candidates
                .iter()
                .all(|pattern| pattern.confidence < 0.5)
        );
    }

    // ---- End-to-end tests ----

    #[test]
    fn test_e2e_mixed_column_patterns() {
        // Simulate a column with mostly emails and some noise
        let mut data: Vec<String> = (0..100).map(|i| format!("user{}@example.com", i)).collect();
        data.push("not_an_email".to_string());
        data.push("also not".to_string());

        let patterns = detect_patterns(&data, None);

        assert!(!patterns.is_empty());
        assert_eq!(patterns[0].name, "Email", "Email should be the top pattern");
        assert!(
            patterns[0].confidence > 0.5,
            "Email confidence should be high"
        );
        assert_eq!(patterns[0].category, PatternCategory::Contact);
    }

    #[test]
    fn test_e2e_all_pattern_categories_present() {
        // Verify that the pattern system covers all expected categories
        let categories: Vec<&PatternCategory> = PATTERN_DEFS.iter().map(|d| &d.category).collect();
        assert!(categories.contains(&&PatternCategory::Contact));
        assert!(categories.contains(&&PatternCategory::Identifier));
        assert!(categories.contains(&&PatternCategory::Network));
        assert!(categories.contains(&&PatternCategory::Geographic));
        assert!(categories.contains(&&PatternCategory::Financial));
        assert!(categories.contains(&&PatternCategory::FilePath));
        assert!(categories.contains(&&PatternCategory::Other));
    }

    #[test]
    fn test_e2e_confidence_never_exceeds_one() {
        let data: Vec<String> = (0..200).map(|i| format!("user{}@example.com", i)).collect();
        let patterns = detect_patterns(&data, Some(Locale::Us));

        for p in &patterns {
            assert!(
                p.confidence <= 1.0,
                "Confidence for {} should not exceed 1.0, got {}",
                p.name,
                p.confidence
            );
        }
    }
}
