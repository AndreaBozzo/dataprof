mod accuracy_comparison;
mod accuracy_exact_values;
mod accuracy_range_names;
mod accuracy_rule_units;
mod all_null_columns;
mod analysis_option_parity;
#[cfg(feature = "parquet")]
mod arrow_map_duplicate_rows;
mod arrow_stream_format;
#[cfg(feature = "async-streaming")]
mod async_bytes_consumed;
#[cfg(feature = "async-streaming")]
mod async_header_gap;
#[cfg(feature = "async-streaming")]
mod async_json_late_keys;
#[cfg(feature = "async-streaming")]
mod async_json_row_cap;
#[cfg(feature = "async-streaming")]
mod async_ragged_row_cap;
#[cfg(feature = "async-streaming")]
mod async_source_provenance;
#[cfg(feature = "async-streaming")]
mod async_stream_format;
#[cfg(feature = "async-streaming")]
mod async_streaming;
mod baseline_gate;
mod benchmark_fixtures;
mod binary_input;
mod boolean_columns;
mod column_native_type;
mod column_order;
mod column_selection_record;
mod column_type_contract;
mod column_type_hint_messages;
mod columns_without_value_checks;
mod common;
mod compare_column_statistics;
mod compare_column_types;
mod complete_records_ratio;
mod composite_key_float_spelling;
mod composite_keys;
mod cross_engine_consistency;
mod csv_bom_chunks;
mod csv_configured_quote;
mod csv_delimiter_header;
mod csv_delimiter_signal;
mod csv_flexible_delimiter;
mod csv_without_records;
#[cfg(feature = "sqlite")]
mod database_option_parity;
#[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
mod database_semantic_hints;
mod date_age_gate;
mod date_column_names;
mod date_consistency;
mod date_gap_gate;
mod date_lag_gate;
mod date_regression_gate;
mod date_share_every_value;
mod date_statistics;
mod decimal_columns;
mod decimal_spread;
mod decimal_widths;
#[cfg(feature = "parquet")]
mod declared_decimals;
#[cfg(feature = "arrow")]
mod declared_not_null;
mod digit_codes;
mod directory_source;
mod distinct_drop_gate;
mod distinct_ratio_units;
mod duplicate_rows_exact_limit;
mod encoding_sample_boundary;
mod error_contract;
mod error_hint_commands;
mod exact_accuracy_rules;
mod exact_consistency_precision;
mod exact_median_interpolation;
mod exact_order_statistics;
mod exact_set_budget;
mod exact_timeliness;
mod exact_type_counters;
mod execution_controls;
mod findings_parity;
mod findings_unrecorded_facts;
mod flat_date_stats;
mod forbid_findings;
mod gate_result_schema;
mod invalid_percentage_gate;
mod json_array_fault_drain;
mod json_fieldless_rows;
mod json_float_digits;
mod json_number_reading;
mod json_unicode_whitespace;
mod json_wide_integers;
mod jsonl_error_reasons;
mod key_column_source;
mod key_uniqueness_units;
mod large_magnitude_parity;
mod large_spread_variance;
mod locale_numbers;
mod locale_tags;
mod memory_row_limits;
mod metric_packs_settings;
mod minute_datetimes;
mod mixed_date_formats;
mod mixed_slash_order_consistency;
mod month_name_dates;
#[cfg(feature = "parquet")]
mod nested_columns;
mod nested_duplicate_rows;
mod null_count_increase_gate;
mod null_markers;
mod null_tokens_reader;
mod null_values;
mod numeric_stability;
mod observed_estimates;
mod oracle;
mod outlier_component_units;
#[cfg(feature = "parquet")]
mod parquet_encoding_parity;
mod partial_io_causes;
#[cfg(feature = "parquet")]
mod partial_schema_parity;
mod pattern_detection;
mod pattern_locale_record;
mod profile_report_schema;
mod progress_routes;
mod quality_contributions;
mod quality_gate_parity;
mod quality_scored_flips;
mod quick_quality_check;
mod ragged_rows;
mod raw_date_forms;
mod release_baselines;
#[cfg(feature = "parquet-async")]
mod remote_parquet_versions;
mod report_delta;
mod report_generator;
mod report_rounding_parity;
mod request_resolution;
mod result_provenance;
mod rfc3339_timestamps;
mod rounding_parity;
mod row_count_change_gate;
mod row_estimation;
mod sampled_outlier_fences;
mod sampled_score_estimate;
mod sampling_strategies;
#[cfg(feature = "arrow")]
mod scan_packs;
mod schema_rules;
mod score_drop_intervals;
mod score_weights_recorded;
mod semantic_hint_duplicates;
mod semantic_hints;
mod shrunk_score_bounds;
mod single_digit_dates;
mod slash_date_order;
mod small_spread_variance;
mod source_identity;
mod spaced_offset_datetimes;
mod statistics_estimators;
mod stop_condition_composition;
mod streaming_allocations;
mod strict_csv_chunk_boundary;
mod strict_csv_row_cap;
#[cfg(feature = "arrow")]
mod struct_null_baseline;
#[cfg(feature = "arrow")]
mod struct_null_rows;
mod summary_exact_dimensions;
mod summary_sampled_dimensions;
mod summary_sampling_applied;
mod summary_source_format;
mod systematic_row_cap;
mod temporal_pairs;
mod temporal_pairs_record;
mod timeliness_age_cutoff;
mod timeliness_clock_gate;
mod timeliness_declared_pairs;
mod timeliness_reference_date;
mod timeliness_role_words;
mod timeliness_slash_order;
mod typed_null_ingestion;
mod unique_column_exact_limit;
mod unique_columns_gate;
mod uniqueness_bounds_past_a_million;
mod unknown_component_coverage;
mod unlisted_component_coverage;
mod unsettled_slash_order;
mod unterminated_quote;
#[cfg(feature = "async-streaming")]
mod url_format_redaction;
mod us_phone_pattern;
mod value_bounds;
mod wide_integer_stats;
mod wildcard_rules_without_columns;
