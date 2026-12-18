//! Lexical recognition and calendar reading of month-name dates.

use chrono::NaiveDate;
use regex::Regex;
use std::collections::HashMap;
use std::sync::LazyLock;

const ENGLISH: u8 = 1;
const GERMAN: u8 = 2;
const ALL_LANGUAGES: u8 = ENGLISH | GERMAN | 4;

// Each list runs from January to December. The space-separated spellings
// within each month share its number.
const MONTH_NAMES: [(u8, [&str; 12]); 4] = [
    (
        ENGLISH,
        [
            "january jan",
            "february feb",
            "march mar",
            "april apr",
            "may",
            "june jun",
            "july jul",
            "august aug",
            "september sep sept",
            "october oct",
            "november nov",
            "december dec",
        ],
    ),
    (
        4,
        [
            "gennaio gen gen.",
            "febbraio feb feb.",
            "marzo mar mar.",
            "aprile apr apr.",
            "maggio mag mag.",
            "giugno giu giu.",
            "luglio lug lug.",
            "agosto ago ago.",
            "settembre set set.",
            "ottobre ott ott.",
            "novembre nov nov.",
            "dicembre dic dic.",
        ],
    ),
    (
        GERMAN,
        [
            "januar jan jan.",
            "februar feb feb.",
            "märz mär mär.",
            "april apr apr.",
            "mai",
            "juni jun jun.",
            "juli jul jul.",
            "august aug aug.",
            "september sep sep. sept sept.",
            "oktober okt okt.",
            "november nov nov.",
            "dezember dez dez.",
        ],
    ),
    (
        4,
        [
            "janvier janv janv.",
            "février févr févr.",
            "mars",
            "avril avr avr.",
            "mai",
            "juin",
            "juillet juil juil.",
            "août",
            "septembre sept sept.",
            "octobre oct oct.",
            "novembre nov nov.",
            "décembre déc déc.",
        ],
    ),
];

static MONTHS: LazyLock<HashMap<&'static str, (u32, u8)>> = LazyLock::new(|| {
    let mut months = HashMap::new();
    for (language, names) in MONTH_NAMES {
        for (index, aliases) in names.into_iter().enumerate() {
            let month = index as u32 + 1;
            for name in aliases.split_ascii_whitespace() {
                let entry = months.entry(name).or_insert((month, 0));
                assert_eq!(entry.0, month, "conflicting month name {name}");
                entry.1 |= language;
            }
        }
    }
    months
});

static FORMS: LazyLock<[(Regex, u8); 4]> = LazyLock::new(|| {
    [
        (
            r"^([0-9]{1,2}) +(\p{L}+\.?) +([0-9]{2}|[0-9]{4})$",
            ALL_LANGUAGES,
        ),
        (
            r"^([0-9]{1,2})\. +(\p{L}+\.?) +([0-9]{2}|[0-9]{4})$",
            GERMAN,
        ),
        (r"^([0-9]{1,2})-(\p{L}+)-([0-9]{2}|[0-9]{4})$", ENGLISH),
        (r"^(\p{L}+) +([0-9]{1,2}),? +([0-9]{2}|[0-9]{4})$", ENGLISH),
    ]
    .map(|(pattern, languages)| {
        (
            Regex::new(pattern).expect("month-name date regex must compile"),
            languages,
        )
    })
});

pub(super) struct MonthNameDate<'a> {
    day: &'a str,
    month: u32,
    year: &'a str,
}

impl MonthNameDate<'_> {
    pub(super) fn calendar_date(&self) -> Option<NaiveDate> {
        // The recognizer bounds the width and only captures ASCII digits.
        let day = self.day.parse().expect("day has at most two digits");
        let year = super::calendar_year(self.year);
        NaiveDate::from_ymd_opt(year, self.month, day)
    }
}

pub(super) fn number(name: &str, dashed: bool) -> Option<u32> {
    let &(month, languages) = MONTHS.get(name.to_lowercase().as_str())?;
    (!dashed || languages & ENGLISH != 0).then_some(month)
}

pub(super) fn may_match(value: &str) -> bool {
    let bytes = value.as_bytes();
    // At least the length of "1 Jan 24". A space or a dash must appear
    // within the first word boundary ("1-", "15. ", "September ").
    if bytes.len() < 8 || !bytes.last().is_some_and(u8::is_ascii_digit) {
        return false;
    }
    if bytes[0].is_ascii_digit() {
        bytes[1..4].iter().any(|byte| matches!(byte, b' ' | b'-'))
    } else {
        bytes[0].is_ascii_alphabetic() && bytes[..bytes.len().min(10)].contains(&b' ')
    }
}

pub(super) fn recognize(value: &str) -> Option<MonthNameDate<'_>> {
    if !may_match(value) {
        return None;
    }
    let day_first = value.as_bytes()[0].is_ascii_digit();
    let forms = if day_first { &FORMS[..3] } else { &FORMS[3..] };
    for (regex, languages) in forms {
        if let Some(captures) = regex.captures(value) {
            let (_, [first, second, year]) = captures.extract();
            let (day, name) = if day_first {
                (first, second)
            } else {
                (second, first)
            };
            let (month, spelling_languages) = MONTHS.get(name.to_lowercase().as_str())?;
            // Short years allow either order in all four languages.
            // Keep the existing language restrictions for full years.
            return (year.len() == 2 || languages & spelling_languages != 0).then_some(
                MonthNameDate {
                    day,
                    month: *month,
                    year,
                },
            );
        }
    }
    None
}
