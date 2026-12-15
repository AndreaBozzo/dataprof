//! Guards for step 1c (#1564): single-pass numeric token handoff from
//! `LexicalTally` into `ParsedNumber`, `ColumnFingerprint`, `ColumnState`,
//! and the Arrow text arms (`Utf8` and `LargeUtf8`).

use dataprof::{ColumnStats, DataType, NullValues};
use dataprof_core::LexicalClass;
use dataprof_metrics::stats::canonical_value::ColumnFingerprint;
use dataprof_metrics::{ColumnPlan, ColumnState, LexicalTally, NumericToken, ParsedNumber};

#[test]
fn classified_token_matches_full_parse_across_numeric_contract() {
    let cases = [
        // Plain integers and signed zeros.
        "0",
        "-0",
        "-00",
        " -0 ",
        "+0",
        "42",
        " +42 ",
        "-7",
        " 123 ",
        // 2^53 boundary and 64-bit extremes.
        "9007199254740991",
        "9007199254740992",
        "9007199254740993",
        "-9007199254740992",
        "-9007199254740993",
        "-9223372036854775808",
        "9223372036854775807",
        "9223372036854775808",
        "18446744073709551615",
        "+18446744073709551615",
        "18446744073709551616",
        // Decimals between DECIMAL_EXACT_DIGITS (11) and TEXT_EXACT_DIGITS (18).
        "9999999999999.01",
        "1234567890.12",
        "0.12345678901",
        // 18+ digit decimals and 40-digit unheld literals.
        "1000000000000000.01",
        "0.1000000000000000001",
        "1234567890123456789012345678901234567891",
        // Subnormals, padded floats, and underflowing literals.
        "-0.0",
        "-0e-400",
        "5e-324",
        "4.9406564584124654e-324",
        "1.2345678e-320",
        "1.2347e-320",
        "1e-400",
        "2e-400",
        "1e-700",
        // Exponents and float-written integers.
        "1e20",
        "123456789012345670000",
        "1e100",
        "1e308",
        "1e400",
        "1e999999999999999999999",
        // Non-finite tokens.
        "NaN",
        "-nan",
        "inf",
        "-inf",
        "Infinity",
        "-Infinity",
        // Leading-zero codes and compact dates.
        "007",
        "08001",
        "000",
        "018446744073709551615",
        "09999999999999999999999999",
        "20240115",
        // Non-numeric tokens.
        "true",
        "false",
        "2024-01-15",
        "hello",
        "1,234.56",
    ];

    for text in cases {
        let mut tally = LexicalTally::new();
        let cell = tally.record_present_classified(text);

        let expected = ParsedNumber::parse(text);
        let actual = ParsedNumber::from_classified(cell);
        assert_eq!(actual, expected, "ParsedNumber::parse mismatch on {text:?}");
        assert_eq!(
            actual.map(|n| n.to_f64().to_bits()),
            expected.map(|n| n.to_f64().to_bits()),
            "f64 bit/sign mismatch on {text:?}"
        );

        let expected_dec = ParsedNumber::parse_decimal(text);
        let actual_dec = ParsedNumber::from_classified_decimal(cell);
        assert_eq!(
            actual_dec, expected_dec,
            "ParsedNumber::parse_decimal mismatch on {text:?}"
        );
        assert_eq!(
            actual_dec.map(|n| n.to_f64().to_bits()),
            expected_dec.map(|n| n.to_f64().to_bits()),
            "decimal f64 bit/sign mismatch on {text:?}"
        );
    }

    // Confirm the actual u64 payload, signed-zero bit, and text-vs-decimal threshold split.
    let mut tally = LexicalTally::new();
    let u64_cell = tally.record_present_classified("18446744073709551615");
    assert_eq!(u64_cell.numeric, NumericToken::IntegerU64(u64::MAX));
    assert_eq!(
        ParsedNumber::from_classified(u64_cell),
        Some(ParsedNumber::Integer(i128::from(u64::MAX)))
    );

    let neg_zero_cell = tally.record_present_classified("-0");
    assert_eq!(
        neg_zero_cell.numeric,
        NumericToken::IntegerI64 {
            value: 0,
            negative_zero: true,
        }
    );
    assert_eq!(
        ParsedNumber::from_classified(neg_zero_cell)
            .unwrap()
            .to_f64()
            .to_bits(),
        (-0.0_f64).to_bits()
    );

    let mid_decimal = tally.record_present_classified("9999999999999.01");
    assert!(matches!(
        ParsedNumber::from_classified(mid_decimal),
        Some(ParsedNumber::Float(_))
    ));
    assert!(matches!(
        ParsedNumber::from_classified_decimal(mid_decimal),
        Some(ParsedNumber::Decimal { .. })
    ));
}

#[test]
fn classified_fingerprint_matches_unclassified_across_edge_cases() {
    let single_cases = [
        "0",
        "-0",
        "00",
        "-07",
        "+42",
        "42",
        "-42",
        " 42 ",
        "9007199254740993",
        "-9223372036854775808",
        "18446744073709551615",
        "018446744073709551615",
        "09999999999999999999999999",
        "007",
        "20240115",
        "12.34",
        "12.340",
        "-0.25",
        "-0.0",
        "0.00",
        ".5",
        "5.",
        "+1.5",
        "1.5e2",
        "1e100",
        "1e400",
        "1e999999999999999999999",
        "1000000000000000.01",
        "1234567890123456789012345678901234567891",
        "0.1",
        "0.10000000000000001",
        "0.1000000000000000100",
        "5e-324",
        "4.9406564584124654e-324",
        "1.5e-320",
        "1.4999833007740245e-320",
        "1.2345678e-320",
        "1.2347e-320",
        "1e-400",
        "2e-400",
        "inf",
        "-inf",
        "true",
        "FALSE",
        "2024-01-15",
        "2024-01-15T10:30:00Z",
        "01/02/2024",
        "31/12/2024",
        "12/31/2024",
        "12/31/24",
        "hello",
    ];

    for value in single_cases {
        let mut tally = LexicalTally::new();
        let cell = tally.record_present_classified(value);

        let mut fp_old = ColumnFingerprint::default();
        fp_old.update_text(value);
        let mut fp_new = ColumnFingerprint::default();
        fp_new.update_classified_cell(value, cell);
        assert_eq!(
            fp_new.finish(1, 0),
            fp_old.finish(1, 0),
            "text fingerprint mismatch on {value:?}"
        );

        let mut fp_dec_old = ColumnFingerprint::default();
        fp_dec_old.update_present_decimal_text(value);
        let mut fp_dec_new = ColumnFingerprint::default();
        fp_dec_new.update_classified_decimal_cell(value, cell);
        assert_eq!(
            fp_dec_new.finish(1, 0),
            fp_dec_old.finish(1, 0),
            "decimal fingerprint mismatch on {value:?}"
        );
    }

    // Surviving NaN text (under a replaced null vocabulary) keeps TEXT encoding.
    let mut tally = LexicalTally::new();
    let nan_cell = tally.record_present_classified("NaN");
    assert_eq!(nan_cell.class, LexicalClass::Numeric);
    let mut fp_old = ColumnFingerprint::default();
    fp_old.update_classified_text("NaN", Some(LexicalClass::Numeric));
    let mut fp_new = ColumnFingerprint::default();
    fp_new.update_classified_cell("NaN", nan_cell);
    assert_eq!(fp_new.finish(1, 0), fp_old.finish(1, 0));
    assert!(fp_new.finish(1, 0).is_some());

    // Slash-date order resolution and mixed-order withholding through the classified path.
    let mut fp_slash = ColumnFingerprint::default();
    for v in ["01/02/2024", "12/31/2024"] {
        let mut t = LexicalTally::new();
        fp_slash.update_classified_cell(v, t.record_present_classified(v));
    }
    let mut fp_iso = ColumnFingerprint::default();
    for v in ["2024-01-02", "2024-12-31"] {
        fp_iso.update_text(v);
    }
    assert_eq!(fp_slash.finish(2, 0), fp_iso.finish(2, 0));

    let mut fp_mixed = ColumnFingerprint::default();
    for v in ["31/12/2024", "12/31/24"] {
        let mut t = LexicalTally::new();
        fp_mixed.update_classified_cell(v, t.record_present_classified(v));
    }
    assert_eq!(fp_mixed.finish(2, 0), None);
}

#[test]
fn column_state_decimal_plan_and_date_pair_return_work_with_token_handoff() {
    // Decimal plan keeps 15-digit decimals exact (above DECIMAL_EXACT_DIGITS = 11,
    // below TEXT_EXACT_DIGITS = 18) and preserves literal fingerprint precision.
    let mut dec_state = ColumnState::bind(ColumnPlan::for_text("amount").with_decimal_values(true));
    for v in [
        "9999999999999.01",
        "9999999999999.02",
        "9999999999999.03",
        "9999999999999.04",
        "9999999999999.05",
    ] {
        dec_state.observe_value(v);
    }
    let profile = dec_state.finish_profile();
    let ColumnStats::Numeric(stats) = profile.stats else {
        panic!("expected numeric stats");
    };
    // Exact sample std dev of 0.01..0.05 is sqrt(0.00025) ~= 0.015811388.
    assert!(
        (stats.std_dev.unwrap() - 0.0158113883).abs() < 1e-7,
        "{stats:?}"
    );
    let exact = stats.exact.expect("exact bounds");
    assert_eq!(exact.min, "9999999999999.01");
    assert_eq!(exact.max, "9999999999999.05");

    // Declared decimal preserves 0.10000000000000001 distinct from 0.1.
    let mut dec_padded = ColumnState::bind(ColumnPlan::for_text("d").with_decimal_values(true));
    dec_padded.observe_value("0.10000000000000001");
    let mut text_short = ColumnState::bind(ColumnPlan::for_text("d"));
    text_short.observe_value("0.1");
    assert_ne!(dec_padded.fingerprint(), text_short.fingerprint());

    // Text-classified dates still return DualDate; numeric/boolean return None.
    let mut mixed = ColumnState::bind(
        ColumnPlan::for_text("mixed").with_matcher(
            NullValues::replace(std::iter::empty::<&str>())
                .for_column("mixed")
                .clone(),
        ),
    );
    assert!(mixed.observe_value("20240115").parsed_date.is_none());
    assert!(mixed.observe_value("true").parsed_date.is_none());
    assert!(mixed.observe_value("2025- 1-01").parsed_date.is_some());
    assert!(mixed.observe_value("2025-01-02").parsed_date.is_some());
    assert_eq!(mixed.total_count(), 4);
    assert_eq!(mixed.date_statistics().finish().min_datetime, "2025-01-01");
    assert_eq!(mixed.date_statistics().finish().max_datetime, "2025-01-02");
}

#[cfg(feature = "arrow")]
#[test]
fn utf8_and_large_utf8_record_batches_match_column_state_on_numeric_contract() {
    use arrow::array::{LargeStringArray, StringArray};
    use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use dataprof_parquet::RecordBatchAnalyzer;
    use std::sync::Arc;

    let values = [
        "9007199254740993",
        "18446744073709551615",
        "-9223372036854775808",
    ];
    let decimal_values = ["1000000000000000.01", "1000000000000000.05"];
    let code_values = ["007", "008", "20240115"];

    let run_route = |col: &[&str]| {
        let schema_utf8 = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Utf8,
            true,
        )]));
        let batch_utf8 = RecordBatch::try_new(
            schema_utf8.clone(),
            vec![Arc::new(StringArray::from(col.to_vec()))],
        )
        .unwrap();
        let mut rba_utf8 = RecordBatchAnalyzer::new();
        rba_utf8.process_batch(&batch_utf8).unwrap();
        let utf8_profile = rba_utf8.to_profiles(false, false, None).pop().unwrap();

        let schema_large = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::LargeUtf8,
            true,
        )]));
        let batch_large = RecordBatch::try_new(
            schema_large.clone(),
            vec![Arc::new(LargeStringArray::from(col.to_vec()))],
        )
        .unwrap();
        let mut rba_large = RecordBatchAnalyzer::new();
        rba_large.process_batch(&batch_large).unwrap();
        let large_profile = rba_large.to_profiles(false, false, None).pop().unwrap();

        let mut state = ColumnState::bind(ColumnPlan::for_text("v"));
        for &v in col {
            state.observe_value(v);
        }
        let state_profile = state.finish_profile();

        assert_eq!(utf8_profile.data_type, state_profile.data_type);
        assert_eq!(large_profile.data_type, state_profile.data_type);
        assert_eq!(utf8_profile.fingerprint, state_profile.fingerprint);
        assert_eq!(large_profile.fingerprint, state_profile.fingerprint);
        assert_eq!(
            serde_json::to_value(&utf8_profile.stats).unwrap(),
            serde_json::to_value(&state_profile.stats).unwrap()
        );
        assert_eq!(
            serde_json::to_value(&large_profile.stats).unwrap(),
            serde_json::to_value(&state_profile.stats).unwrap()
        );
        state_profile
    };

    let wide = run_route(&values);
    assert_eq!(wide.data_type, DataType::Integer);
    let ColumnStats::Numeric(wide_stats) = wide.stats else {
        panic!("expected numeric stats for wide integers");
    };
    let exact = wide_stats.exact.expect("exact wide bounds");
    assert_eq!(exact.min, "-9223372036854775808");
    assert_eq!(exact.max, "18446744073709551615");

    let dec = run_route(&decimal_values);
    assert_eq!(dec.data_type, DataType::Float);
    let ColumnStats::Numeric(dec_stats) = dec.stats else {
        panic!("expected numeric stats for 18-digit decimals");
    };
    // Both values round to the same f64 (1e15); keeping exact digits preserves
    // their sample std_dev = 0.04 / sqrt(2) ~= 0.0282842712 rather than 0.0.
    let expected_std = 0.04_f64 / 2.0_f64.sqrt();
    assert!(
        (dec_stats.std_dev.unwrap() - expected_std).abs() < 1e-9,
        "{dec_stats:?}"
    );

    let codes = run_route(&code_values);
    assert_eq!(codes.data_type, DataType::String);
    assert!(codes.fingerprint.is_some());
}
