//! Custom serde serialization helpers for formatting numeric values with appropriate precision.
//!
//! # The rounding convention
//!
//! Every serialized float in a dataprof report follows one convention, and the
//! Python bindings implement the same one so that both layers report identical
//! numbers for identical data (#513).
//!
//! **Precision** is chosen by what the number *is*, not by which struct it
//! lives in:
//!
//! | Kind | Precision | Examples |
//! | --- | --- | --- |
//! | `0..100` percentage | 2dp | `null_percentage`, `missing_values_ratio`, `coefficient_of_variation` |
//! | moment statistic | 4dp, at most 12 significant digits | `mean`, `std_dev`, `variance`, `skewness`, `kurtosis` |
//! | other statistic | 4dp | `avg_length` |
//! | data value | 4dp | `min`, `max`, `median`, `mode` |
//! | `0..1` ratio | 4dp | `true_ratio`, `uniqueness_ratio` |
//!
//! A `0..1` ratio takes 4dp so that it carries the same resolution as the
//! equivalent percentage at 2dp; rounding one at 2dp would collapse every value
//! below 0.005 to zero. Data values take 4dp because a profiler must not report
//! a `min` the column never contained.
//!
//! Quartiles are the deliberate exception: they stay at 2dp because they are
//! read as distribution landmarks rather than as exact values.
//!
//! A moment statistic is accumulated, and its last bits depend on the order
//! the values were added in, which differs between input routes. Four decimals
//! absorb that drift only while they are finer than it, below about 1e11; past
//! that the serialized values of two routes differed (#1178). So a moment
//! statistic keeps at most 12 significant digits as well: below 1e8 that is
//! the 4dp value, above it the digits where the drift lives are dropped. Data
//! values are read, not accumulated, so they keep 4dp at any magnitude.
//!
//! **Tie-breaking** rounds the stored `f64`, ties away from zero — that is,
//! `(v * 10^n).round() / 10^n`, since [`f64::round`] rounds half away from
//! zero. This reports the value actually held rather than the shortest decimal
//! string that happens to print for it. The two differ only when a value's
//! shortest representation is an exact tie at the target precision while its
//! binary value is not: `23.0 / 4000.0 * 100.0` prints as `0.575` but is stored
//! just below it, and so rounds to `0.57`.

use serde::{Deserialize, Serializer};

/// Decode a fingerprint if the column document carries one.
#[doc(hidden)]
pub fn deserialize_column_fingerprint<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    if value.len() != 32
        || !value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(serde::de::Error::custom(
            "fingerprint must contain 32 lowercase hexadecimal digits",
        ));
    }
    Ok(Some(value))
}

/// Decode a SHA-256 content digest if the source identity carries one.
#[doc(hidden)]
pub fn deserialize_sha256_hex<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(serde::de::Error::custom(
            "content_sha256 must contain 64 lowercase hexadecimal digits",
        ));
    }
    Ok(Some(value))
}

fn round_finite(value: f64, scale: f64) -> f64 {
    let scaled = value * scale;
    if scaled.is_finite() {
        scaled.round() / scale
    } else {
        // At this magnitude every representable value is already integral.
        // Scaling must not turn a finite statistic into a serialized null.
        value
    }
}

/// Significant digits a moment statistic keeps, besides its 4 decimals.
const STATISTIC_SIGNIFICANT_DIGITS: i32 = 12;

/// `10^exponent` as the `f64` nearest to it, as Python's `float("1e…")`
/// reads it, so both layers round at the same unit.
fn power_of_ten(exponent: i32) -> f64 {
    format!("1e{exponent}")
        .parse()
        .expect("a power of ten is a valid float literal")
}

/// The exponent of the leading digit of a positive, finite `magnitude`.
/// `log10` can be off by one next to a power of ten, so the estimate is
/// checked against the powers themselves.
fn decimal_exponent(magnitude: f64) -> i32 {
    let estimate = magnitude.log10().floor() as i32;
    if power_of_ten(estimate) > magnitude {
        estimate - 1
    } else if power_of_ten(estimate + 1) <= magnitude {
        estimate + 1
    } else {
        estimate
    }
}

/// The value [`round_statistic`] serializes: 4 decimal places, and at most
/// `STATISTIC_SIGNIFICANT_DIGITS` significant digits (#1178).
pub fn rounded_statistic(value: f64) -> f64 {
    // Below 1e8, 4 decimals keep at most 12 significant digits.
    if value.abs() < 1e8 || !value.is_finite() {
        return round_finite(value, 10000.0);
    }
    let places = STATISTIC_SIGNIFICANT_DIGITS - 1 - decimal_exponent(value.abs());
    if places >= 0 {
        return round_finite(value, power_of_ten(places));
    }
    // Read back from its decimal form, so the result is the `f64` nearest the
    // rounded value: multiplying the steps by the unit can land an ulp away,
    // and print with more digits than were kept.
    let steps = (value / power_of_ten(-places)).round();
    format!("{steps}e{}", -places)
        .parse()
        .expect("a rounded statistic is a valid float literal")
}

/// Round a moment statistic (`mean`, `std_dev`, `variance`, `skewness`,
/// `kurtosis`) with [`rounded_statistic`]. Returns null for NaN or infinite
/// values.
pub fn round_statistic<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if !value.is_finite() {
        return serializer.serialize_none();
    }
    serializer.serialize_f64(rounded_statistic(*value))
}

/// [`round_statistic`] for an `Option<f64>`. Returns null for None or
/// non-finite values.
pub fn round_statistic_opt<S>(value: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match value {
        Some(v) if v.is_finite() => serializer.serialize_some(&rounded_statistic(*v)),
        _ => serializer.serialize_none(),
    }
}

/// The value [`round_2`] would serialize, for code that compares against it.
///
/// A threshold compared with a full-precision percentage can answer
/// differently from the same threshold compared with the serialized one, so a
/// report read back from its document would disagree with the report that
/// wrote it. Comparing the rounded value keeps them on the same side.
pub fn rounded_2(value: f64) -> f64 {
    round_finite(value, 100.0)
}

/// Round f64 to 2 decimal places (for `0..100` percentages).
/// Returns null for NaN or infinite values.
pub fn round_2<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if !value.is_finite() {
        return serializer.serialize_none();
    }
    serializer.serialize_f64(round_finite(*value, 100.0))
}

/// The value [`round_4`] would serialize, for code that compares against it.
///
/// Matches [`rounded_2`] for 4-decimal data values such as `min` and `max`:
/// comparing a float column's extreme at this precision keeps a live report
/// and the same report read back from JSON on the same side of a bound.
pub fn rounded_4(value: f64) -> f64 {
    round_finite(value, 10000.0)
}

/// A float extreme at the 4 decimals a report shows, the same whether the
/// report is live or was read back from its JSON.
///
/// `rounded_4` is not idempotent at every magnitude: near `4e11` the scaled
/// value can land on a half, so rounding the serialized maximum again moves
/// it by one unit of the fourth decimal, and a bound equal to the shown value
/// passed live and failed after a reload. Rounding until the value stops
/// moving gives both sides the same number; it settles in one extra step on
/// every value sampled, and the cap only guards the loop.
pub fn settled_rounded_4(value: f64) -> f64 {
    let mut shown = rounded_4(value);
    for _ in 0..8 {
        let again = rounded_4(shown);
        if again == shown {
            break;
        }
        shown = again;
    }
    shown
}

/// Round f64 to 4 decimal places (statistics, data values, and `0..1` ratios).
/// Returns null for NaN or infinite values.
pub fn round_4<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if !value.is_finite() {
        return serializer.serialize_none();
    }
    serializer.serialize_f64(rounded_4(*value))
}

/// Round `Option<f64>` to 2 decimal places (for `0..100` percentages).
/// Returns null for None or non-finite values.
pub fn round_2_opt<S>(value: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match value {
        Some(v) if v.is_finite() => {
            let rounded = round_finite(*v, 100.0);
            serializer.serialize_some(&rounded)
        }
        _ => serializer.serialize_none(),
    }
}

/// Round `Option<f64>` to 4 decimal places (statistics, data values, ratios).
/// Returns null for None or non-finite values.
pub fn round_4_opt<S>(value: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match value {
        Some(v) if v.is_finite() => {
            let rounded = rounded_4(*v);
            serializer.serialize_some(&rounded)
        }
        _ => serializer.serialize_none(),
    }
}

/// Read a field that is nullable but required: `null` becomes `None`, and a
/// missing key is an error. Any `deserialize_with` turns off serde's rule that
/// a missing `Option` field reads as `None`, which would otherwise let a
/// malformed document pass as an unrepresentable value.
pub fn required_nullable<'de, D>(deserializer: D) -> Result<Option<f64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    serde::Deserialize::deserialize(deserializer)
}

/// Round Quartiles fields to 2 decimal places: distribution landmarks are
/// read as approximate positions, not as exact values.
pub mod quartiles {
    use super::*;
    use crate::profile::Quartiles;

    pub fn serialize<S>(value: &Option<Quartiles>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(q) => {
                use serde::Serialize;

                #[derive(Serialize)]
                struct RoundedQuartiles {
                    #[serde(serialize_with = "round_2")]
                    q1: f64,
                    #[serde(serialize_with = "round_2")]
                    q2: f64,
                    #[serde(serialize_with = "round_2")]
                    q3: f64,
                    #[serde(serialize_with = "round_2_opt")]
                    iqr: Option<f64>,
                }

                let rounded = RoundedQuartiles {
                    q1: q.q1,
                    q2: q.q2,
                    q3: q.q3,
                    iqr: q.iqr,
                };
                serializer.serialize_some(&rounded)
            }
            None => serializer.serialize_none(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::Quartiles;
    use serde::Serialize;
    use serde_json::json;

    #[derive(Serialize)]
    struct Round2Value {
        #[serde(serialize_with = "round_2")]
        value: f64,
    }

    #[derive(Serialize)]
    struct Round4Value {
        #[serde(serialize_with = "round_4")]
        value: f64,
    }

    #[derive(Serialize)]
    struct Round2OptValue {
        #[serde(serialize_with = "round_2_opt")]
        value: Option<f64>,
    }

    #[derive(Serialize)]
    struct Round4OptValue {
        #[serde(serialize_with = "round_4_opt")]
        value: Option<f64>,
    }

    #[derive(Serialize)]
    struct QuartilesValue {
        #[serde(serialize_with = "quartiles::serialize")]
        value: Option<Quartiles>,
    }

    #[test]
    fn test_round_2_serializes_rounded_value() {
        let value = Round2Value { value: 12.345 };
        let json = serde_json::to_value(value).unwrap();
        assert_eq!(json, json!({ "value": 12.35 }));
    }

    #[test]
    fn test_round_4_serializes_rounded_value() {
        let value = Round4Value { value: 12.34567 };
        let json = serde_json::to_value(value).unwrap();
        assert_eq!(json, json!({ "value": 12.3457 }));
    }

    #[test]
    fn test_non_finite_values_serialize_as_null() {
        let round_2_json = serde_json::to_value(Round2Value { value: f64::NAN }).unwrap();
        let round_4_json = serde_json::to_value(Round4Value {
            value: f64::INFINITY,
        })
        .unwrap();

        assert_eq!(round_2_json, json!({ "value": null }));
        assert_eq!(round_4_json, json!({ "value": null }));
    }

    #[test]
    fn rounding_preserves_large_finite_values() {
        for value in [f64::MAX, -f64::MAX, 1e308, -1e308] {
            let expected = json!({ "value": value });
            assert_eq!(
                serde_json::to_value(Round2Value { value }).unwrap(),
                expected
            );
            assert_eq!(
                serde_json::to_value(Round4Value { value }).unwrap(),
                expected
            );
            assert_eq!(
                serde_json::to_value(Round2OptValue { value: Some(value) }).unwrap(),
                expected
            );
            assert_eq!(
                serde_json::to_value(Round4OptValue { value: Some(value) }).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn test_optional_rounders_handle_some_none_and_non_finite() {
        let rounded_2 = serde_json::to_value(Round2OptValue { value: Some(9.876) }).unwrap();
        let rounded_4 = serde_json::to_value(Round4OptValue {
            value: Some(9.87654),
        })
        .unwrap();
        let none_2 = serde_json::to_value(Round2OptValue { value: None }).unwrap();
        let nan_4 = serde_json::to_value(Round4OptValue {
            value: Some(f64::NAN),
        })
        .unwrap();

        assert_eq!(rounded_2, json!({ "value": 9.88 }));
        assert_eq!(rounded_4, json!({ "value": 9.8765 }));
        assert_eq!(none_2, json!({ "value": null }));
        assert_eq!(nan_4, json!({ "value": null }));
    }

    #[test]
    fn test_quartiles_serializer_rounds_each_field() {
        let value = QuartilesValue {
            value: Some(Quartiles {
                q1: 1.234,
                q2: 2.345,
                q3: 3.456,
                iqr: Some(2.222),
            }),
        };
        let json = serde_json::to_value(value).unwrap();

        assert_eq!(
            json,
            json!({
                "value": {
                    "q1": 1.23,
                    "q2": 2.35,
                    "q3": 3.46,
                    "iqr": 2.22
                }
            })
        );
    }

    #[test]
    fn test_quartiles_serializer_handles_none() {
        let value = QuartilesValue { value: None };
        let json = serde_json::to_value(value).unwrap();
        assert_eq!(json, json!({ "value": null }));
    }
}
