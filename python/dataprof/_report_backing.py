"""Normalize saved report layouts into the shared accessor protocol.

This module only decodes the document's layout and legacy defaults. Public
properties and methods live in _accessors, exactly as for native reports.
"""

from __future__ import annotations

import json
import math
import re
from datetime import date as _date
from typing import Any

from ._accessors import ColumnProfile, _Field, _MappingAccessor, _ReportView
from ._arguments import _USIZE_MAX
from ._columns import _LEXICAL_CLASS_ORDER, _homogeneity_counts
from ._dataprof import decode_null_tokens_json as _decode_null_tokens_json
from ._report_schema import _QUALITY_DIMENSIONS

# The states a `quality_status` document may declare, and whether each one
# comes with a quality assessment. `computed` is the only state that does.
_QUALITY_STATES = {
    "computed": True,
    "not_requested": False,
    "no_data": False,
    "withheld_by_projection": False,
    "failed": False,
    "unrecorded": False,
}


_MISSING = object()


def _read_quality_status(status: Any, assessed: bool) -> tuple[str, str | None]:
    """Read `quality_status` back, refusing a document that contradicts itself.

    The Rust reader already rejects an unknown state and a `failed` with no
    message, so accepting them here would make the same file load in one
    language and fail in the other. Worse, both re-serialize to a document the
    committed schema rejects: a report would round-trip into an invalid one.

    A state that disagrees with the presence of `quality` is refused for the
    reason the field exists at all -- a gate must not be handed an assessment
    by a report that says the computation never finished.

    Only an *absent* key is legacy. An explicit ``null`` is a malformed current
    document, which the committed schema also rejects, so it is not repaired
    into a reason the writer never recorded.
    """
    if status is _MISSING:
        # Written before the field existed. An assessment proves the
        # computation ran; its absence proves nothing.
        return ("computed" if assessed else "unrecorded"), None

    if not isinstance(status, dict):
        raise ValueError(f"quality_status must be an object, got {type(status).__name__}")

    state = status.get("state")
    # Check the type before the membership test: an unhashable value such as a
    # list raises TypeError out of `in`, which is not the ValueError this
    # function promises for a malformed document.
    if not isinstance(state, str) or state not in _QUALITY_STATES:
        raise ValueError(
            f"unknown quality_status state {state!r}; expected one of "
            f"{', '.join(sorted(_QUALITY_STATES))}"
        )

    error = status.get("error")
    if state == "failed":
        if not isinstance(error, str):
            raise ValueError("quality_status `failed` must carry a string `error`")
    elif error is not None:
        raise ValueError(f"quality_status {state!r} must not carry an `error`")

    if _QUALITY_STATES[state] != assessed:
        raise ValueError(
            f"quality_status {state!r} contradicts the report: quality is "
            f"{'present' if assessed else 'absent'}"
        )
    return state, error if state == "failed" else None


_DEFAULT_SCORE_WEIGHTS = {
    "completeness": 0.25,
    "consistency": 0.20,
    "uniqueness": 0.15,
    "accuracy": 0.15,
    "timeliness": 0.10,
    "validity": 0.10,
    "precision": 0.05,
}


def _read_field(
    document: dict[str, Any],
    key: str,
    path: str,
    expected: str,
    accepts: Any,
    default: Any,
) -> Any:
    """Read one field as the committed schema types it (#763).

    Only a missing key takes `default`, the documented compatibility value. A
    value of the wrong type is refused with the field's path: read as the
    default it would become a believable flag, count, "not analyzed" or
    "analyzed, nothing found" that the writer never recorded.
    """
    if key not in document:
        return default
    value = document[key]
    if not accepts(value):
        raise ValueError(f"from_dict(): {path!r} must be {expected}, got {value!r}.")
    return value


def _is_bool(value: Any) -> bool:
    return isinstance(value, bool)


def _is_optional_list_of_strings(value: Any) -> bool:
    return value is None or (
        isinstance(value, list) and all(isinstance(item, str) for item in value)
    )


def _is_count(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _is_finite_number(value: Any) -> bool:
    # bool before int: bool is an int subclass, and True == 1.
    if not isinstance(value, int | float) or isinstance(value, bool):
        return False
    try:
        return math.isfinite(float(value))
    except (OverflowError, ValueError):
        return False


#: Why the value-level quality checks skip a column, as the Rust
#: `ValueChecksSkipReason` names it. An unknown reason is rejected, as Rust does.
_VALUE_CHECKS_SKIP_REASONS = ("nested",)


def _is_columns_without_value_checks(value: Any) -> bool:
    return isinstance(value, list) and all(
        isinstance(entry, dict)
        and isinstance(entry.get("column"), str)
        and entry.get("reason") in _VALUE_CHECKS_SKIP_REASONS
        for entry in value
    )


def _is_list_of_mappings(value: Any) -> bool:
    return isinstance(value, list) and all(isinstance(entry, dict) for entry in value)


def _is_list_of_dimension_names(value: Any) -> bool:
    return isinstance(value, list) and all(
        isinstance(entry, str) and entry in _QUALITY_DIMENSIONS for entry in value
    )


def _is_homogeneity_counts(value: Any) -> bool:
    if not isinstance(value, dict):
        return False
    return all(name in value and _is_count(value[name]) for name in _LEXICAL_CLASS_ORDER)


_I32_MIN = -(2**31)
_I32_MAX = 2**31 - 1
_U32_MAX = 2**32 - 1
_I64_MIN = -(2**63)
_I64_MAX = 2**63 - 1
# Integer keys in JSON number form, as the canonical reader parses them: no
# leading zeros, so "1" and "01" cannot both name month 1.
_SIGNED_INT_KEY = re.compile(r"0|-?[1-9][0-9]*")
_UNSIGNED_INT_KEY = re.compile(r"0|[1-9][0-9]*")
_SLASH_DATE_ORDERS = ("day_first", "month_first", "assumed_day_first", "mixed")


def _is_int_distribution(value: Any, pattern: re.Pattern[str], low: int, high: int) -> bool:
    if not isinstance(value, dict):
        return False
    for key, count in value.items():
        if not isinstance(key, str) or not pattern.fullmatch(key):
            return False
        parsed = int(key)
        if not (low <= parsed <= high):
            return False
        if not _is_count(count) or count > _USIZE_MAX:
            return False
    return True


def _is_year_distribution(value: Any) -> bool:
    return _is_int_distribution(value, _SIGNED_INT_KEY, _I32_MIN, _I32_MAX)


def _is_u32_distribution(value: Any) -> bool:
    return _is_int_distribution(value, _UNSIGNED_INT_KEY, 0, _U32_MAX)


def _is_string_distribution(value: Any) -> bool:
    return isinstance(value, dict) and all(
        isinstance(key, str) and _is_count(count) and count <= _USIZE_MAX
        for key, count in value.items()
    )


def _is_date_gap(value: Any) -> bool:
    if not isinstance(value, dict):
        return False
    days = value.get("days")
    return (
        isinstance(days, int)
        and not isinstance(days, bool)
        and _I64_MIN <= days <= _I64_MAX
        and isinstance(value.get("from"), str)
        and isinstance(value.get("to"), str)
    )


def _is_native_type(value: Any) -> bool:
    return (
        isinstance(value, dict)
        and isinstance(value.get("system"), str)
        and isinstance(value.get("name"), str)
    )


def _column_accessor(document: dict[str, Any], path: str) -> _MappingAccessor:
    values = dict(document)
    values["fingerprint"] = _read_field(
        document,
        "fingerprint",
        f"{path}.fingerprint",
        "32 lowercase hexadecimal digits",
        lambda value: (
            isinstance(value, str)
            and len(value) == 32
            and all(digit in "0123456789abcdef" for digit in value)
        ),
        None,
    )
    values["invalid_count"] = _read_field(
        document,
        "invalid_count",
        f"{path}.invalid_count",
        "a non-negative integer or null",
        lambda value: value is None or (_is_count(value) and value <= _USIZE_MAX),
        None,
    )
    # `null` is the schema's "not analyzed", the same answer as a missing key.
    stats = _read_field(
        document,
        "stats",
        f"{path}.stats",
        "a mapping or null",
        lambda value: value is None or isinstance(value, dict),
        None,
    )
    # The shared accessor declares its persisted location. There is no second
    # stat-attribute list to drift, and unknown keys cannot override core fields.
    for name, field in vars(ColumnProfile).items():
        if isinstance(field, _Field) and field._document_section == "stats":
            values[name] = stats.get(name) if stats is not None else None
    if stats is not None:
        for key in ("min_datetime", "max_datetime"):
            values[key] = _read_field(
                stats,
                key,
                f"{path}.stats.{key}",
                "a string",
                lambda value: isinstance(value, str),
                None,
            )
        duration = _read_field(
            stats,
            "duration_days",
            f"{path}.stats.duration_days",
            "a finite number",
            _is_finite_number,
            None,
        )
        values["duration_days"] = float(duration) if duration is not None else None
        for key, expected, predicate in (
            (
                "year_distribution",
                "a mapping of year strings to counts",
                _is_year_distribution,
            ),
            (
                "month_distribution",
                "a mapping of month strings to counts",
                _is_u32_distribution,
            ),
            (
                "day_of_week_distribution",
                "a mapping of weekday names to counts",
                _is_string_distribution,
            ),
            (
                "hour_distribution",
                "a mapping of hour strings to counts",
                _is_u32_distribution,
            ),
        ):
            dist = _read_field(stats, key, f"{path}.stats.{key}", expected, predicate, None)
            values[key] = dict(dist) if dist is not None else None
        values["slash_date_order"] = _read_field(
            stats,
            "slash_date_order",
            f"{path}.stats.slash_date_order",
            f"one of {', '.join(_SLASH_DATE_ORDERS)}",
            lambda value: isinstance(value, str) and value in _SLASH_DATE_ORDERS,
            None,
        )
        gap = _read_field(
            stats,
            "largest_gap",
            f"{path}.stats.largest_gap",
            "a mapping with integer 'days' and string 'from' and 'to'",
            _is_date_gap,
            None,
        )
        values["largest_gap"] = (
            {"days": gap["days"], "from": gap["from"], "to": gap["to"]} if gap is not None else None
        )
    homogeneity = _read_field(
        document,
        "type_homogeneity",
        f"{path}.type_homogeneity",
        "a four-count mapping or null",
        lambda value: value is None or _is_homogeneity_counts(value),
        None,
    )
    values["type_homogeneity"] = (
        _homogeneity_counts(homogeneity) if homogeneity is not None else None
    )
    native_type = _read_field(
        document,
        "native_type",
        f"{path}.native_type",
        "a mapping with string 'system' and 'name', or null",
        lambda value: value is None or _is_native_type(value),
        None,
    )
    values["native_type"] = (
        {"system": native_type["system"], "name": native_type["name"]}
        if native_type is not None
        else None
    )
    patterns = _read_field(
        document,
        "patterns",
        f"{path}.patterns",
        "a list of mappings or null",
        lambda value: value is None or _is_list_of_mappings(value),
        None,
    )
    values["patterns"] = (
        [
            _MappingAccessor(
                {
                    **p,
                    "confidence": _read_field(
                        p,
                        "confidence",
                        f"{path}.patterns[{index}].confidence",
                        "a finite number",
                        _is_finite_number,
                        0.0,
                    ),
                }
            )
            for index, p in enumerate(patterns)
        ]
        if patterns is not None
        else None
    )
    return _MappingAccessor(values)


def _quality_accessor(document: dict[str, Any]) -> _MappingAccessor:
    values = dict(document)
    overall_score = _read_field(
        document,
        "overall_score",
        "quality.overall_score",
        "a finite number or null",
        lambda value: value is None or _is_finite_number(value),
        None,
    )
    values["overall_score"] = overall_score
    values["overall_quality_score"] = float(overall_score) if overall_score is not None else None
    values["low_sample_warning"] = _read_field(
        document,
        "low_sample_warning",
        "quality.low_sample_warning",
        "a boolean",
        _is_bool,
        False,
    )
    values["assessed_dimensions"] = list(
        _read_field(
            document,
            "assessed_dimensions",
            "quality.assessed_dimensions",
            "a list of known dimension names",
            _is_list_of_dimension_names,
            [],
        )
    )
    dimension_scores = _read_field(
        document,
        "dimension_scores",
        "quality.dimension_scores",
        "a mapping",
        lambda value: isinstance(value, dict),
        dict.fromkeys(_QUALITY_DIMENSIONS),
    )
    read_scores = dict(dimension_scores)
    for dim, score in dimension_scores.items():
        if score is not None and not _is_finite_number(score):
            raise ValueError(
                f"from_dict(): 'quality.dimension_scores.{dim}' must be a finite number or null, "
                f"got {score!r}."
            )
        read_scores[dim] = float(score) if score is not None else None
    values["dimension_scores"] = read_scores
    values["score_weights"] = _read_score_weights(document)
    _check_timeliness_clock(document)
    _check_dimension_contributions(document)
    # Reports from 0.14.x and earlier wrote key_uniqueness: 100.0 as a
    # placeholder when no key column was measured (key_column is None or
    # key_values_checked == 0). Normalize it to None as the Rust reader does.
    uniqueness = document.get("uniqueness")
    if isinstance(uniqueness, dict):
        uniqueness = dict(uniqueness)
        if uniqueness.get("key_column") is None or uniqueness.get("key_values_checked") == 0:
            uniqueness["key_uniqueness"] = None
        values["uniqueness"] = uniqueness
    # Whether the summary named its weights. Before 0.12 a summary dropped
    # custom weights, so the defaults filled in above may not be the ones
    # behind its stored score, and a re-export must not claim they are.
    values["score_weights_recorded"] = "score_weights" in document
    return _MappingAccessor(values)


_CALENDAR_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")


def _is_calendar_date(value: Any) -> bool:
    """A real date written ``YYYY-MM-DD``, as the Rust reader takes it.

    ``date.fromisoformat`` alone also takes ``20260610`` and week dates, which
    ``compare()`` would then refuse.
    """
    if not (isinstance(value, str) and _CALENDAR_DATE.fullmatch(value)):
        return False
    try:
        _date.fromisoformat(value)
    except ValueError:
        return False
    return True


def _is_contribution_rule_value(value: Any) -> bool:
    if isinstance(value, bool):
        return True
    if isinstance(value, int):
        return True
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, str):
        return True
    if isinstance(value, list):
        return all(isinstance(item, str) for item in value)
    return False


def _is_contribution_coverage(value: Any) -> bool:
    if value == "complete":
        return True
    if isinstance(value, dict) and set(value.keys()) == {"sampled"}:
        sampled = value["sampled"]
        if isinstance(sampled, dict) and set(sampled.keys()) == {"sample_size", "population"}:
            size = sampled["sample_size"]
            population = sampled["population"]
            return (
                not isinstance(size, bool)
                and isinstance(size, int)
                and 0 <= size <= _USIZE_MAX
                and not isinstance(population, bool)
                and isinstance(population, int)
                and 0 <= population <= _USIZE_MAX
            )
    return False


def _check_dimension_contributions(document: dict[str, Any]) -> None:
    """Refuse malformed or explicitly null ``quality.<dim>.contributions``."""
    for dimension in _QUALITY_DIMENSIONS:
        block = document.get(dimension)
        if not isinstance(block, dict) or "contributions" not in block:
            continue
        entries = block["contributions"]
        if not isinstance(entries, list):
            raise ValueError(
                f"from_dict(): 'quality.{dimension}.contributions' must be a list, got {entries!r}."
            )
        for index, entry in enumerate(entries):
            path = f"quality.{dimension}.contributions[{index}]"
            if not isinstance(entry, dict):
                raise ValueError(f"from_dict(): '{path}' must be an object, got {entry!r}.")
            column = entry.get("column")
            if column is not None and not isinstance(column, str):
                raise ValueError(
                    f"from_dict(): '{path}.column' must be a string or null, got {column!r}."
                )
            component = entry.get("component")
            if not isinstance(component, str) or not component:
                raise ValueError(
                    f"from_dict(): '{path}.component' must be a non-empty string, "
                    f"got {component!r}."
                )
            for field in ("checked", "failing"):
                count = entry.get(field)
                if isinstance(count, bool) or not isinstance(count, int) or count < 0:
                    raise ValueError(
                        f"from_dict(): '{path}.{field}' must be a non-negative integer, "
                        f"got {count!r}."
                    )
            scored = entry.get("scored")
            if not isinstance(scored, bool):
                raise ValueError(f"from_dict(): '{path}.scored' must be a boolean, got {scored!r}.")
            rule = entry.get("rule")
            if not isinstance(rule, dict) or not all(
                isinstance(k, str) and _is_contribution_rule_value(v) for k, v in rule.items()
            ):
                raise ValueError(
                    f"from_dict(): '{path}.rule' must be a mapping of rule values, got {rule!r}."
                )
            coverage = entry.get("coverage")
            if not _is_contribution_coverage(coverage):
                raise ValueError(
                    f"from_dict(): '{path}.coverage' must be 'complete' or "
                    f"{{'sampled': {{'sample_size': int, 'population': int}}}}, got {coverage!r}."
                )


def _check_timeliness_clock(document: dict[str, Any]) -> None:
    """Refuse a malformed ``quality.timeliness.clock`` (#903).

    Absent means the summary did not record one; anything present must be the
    object the Rust summary writes, as ``compare()`` reads it.
    """
    timeliness = document.get("timeliness")
    if not isinstance(timeliness, dict) or "clock" not in timeliness:
        return
    clock = timeliness["clock"]
    if not (
        isinstance(clock, dict)
        and clock.get("mode") in ("fixed", "rolling")
        and _is_calendar_date(clock.get("reference_date"))
        and clock.get("timezone") == "UTC"
        and _is_finite_number(clock.get("max_data_age_years"))
    ):
        raise ValueError(
            "from_dict(): 'quality.timeliness.clock' must be an object with mode "
            "'fixed' or 'rolling', a YYYY-MM-DD reference_date, timezone 'UTC' and a finite "
            f"max_data_age_years, got {clock!r}."
        )


def _read_score_weights(document: dict[str, Any]) -> dict[str, float]:
    """Read the weights as the Rust reader reads `QualityScoreWeights`.

    Only a missing key takes the defaults. A mapping fills its missing
    dimensions from them and ignores unknown ones; anything else is an error,
    since substituted weights would sit next to a score they did not produce.
    Weights must be finite: JSON cannot carry NaN or infinity, so the Rust
    reader never accepts them, and neither does an integer beyond f64 range.
    """
    if "score_weights" not in document:
        return dict(_DEFAULT_SCORE_WEIGHTS)
    weights = document["score_weights"]
    if not isinstance(weights, dict):
        raise ValueError(
            f"from_dict(): 'quality.score_weights' must be a mapping of numbers, got {weights!r}."
        )
    read = {}
    for name, default in _DEFAULT_SCORE_WEIGHTS.items():
        value = weights.get(name, default)
        number = math.nan
        if not isinstance(value, bool) and isinstance(value, int | float):
            try:
                number = float(value)
            except OverflowError:
                number = math.inf
        if not math.isfinite(number):
            raise ValueError(
                f"from_dict(): 'quality.score_weights.{name}' must be a finite number, "
                f"got {value!r}."
            )
        read[name] = number
    return read


# Each named metric definition and the values a document may record for it, in
# the order the Rust writer emits them. `null_tokens` (None here) accepts either
# `"common_markers"` or a version-1 object and is validated through the Rust
# decoder below.
_METRIC_SEMANTICS: dict[str, tuple[str, ...] | None] = {
    "text_length_unit": ("unicode_scalar",),
    "null_tokens": None,
    "struct_parent_nulls": ("propagated",),
    "pattern_match_count": ("validated",),
    "shape_moments": ("adjusted_sample",),
    "statistic_rounding": ("four_decimals_twelve_significant",),
    "range_rule_count": ("violating_values",),
    "key_uniqueness_units": ("non_null_values",),
    "distinct_ratio_units": ("non_null_values",),
    "outlier_units": ("tested_values",),
    "key_column_source": ("declared",),
    "accuracy_comparison": ("exact_values",),
    "json_number_reading": ("literal_digits",),
    "sampled_score_estimator": ("population_weighted",),
    "date_statistics": ("every_value",),
    "outlier_spread": ("nonzero_iqr",),
    "date_forms": (
        "spaced_iso_datetimes",
        "minute_datetimes",
        "single_digit_dates",
        "month_name_dates",
    ),
    "value_facts": ("scan_tallies",),
    "timeliness_staleness": ("declared_only",),
    "precision_scoring": ("diagnostic_literal_scale",),
    "accuracy_scoring": ("rules_only",),
    "completeness_scoring": ("cell_share",),
    "column_fingerprint": ("xxh3_128_sum_v1",),
    "slash_date_consistency": ("majority_order",),
    "temporal_pair_order": ("timestamp",),
    "decimal_separator_values": ("numbers",),
}


#: The values `analysis_settings.pattern_locale` may hold, as the Rust
#: `PatternLocale` serializes them: no locale, or a supported locale's code.
_PATTERN_LOCALES = ("none", "CA", "DE", "FR", "GB", "IT", "US")

#: The names `analysis_settings.metric_packs` may list, as the Rust
#: `MetricPack` serializes them.
_METRIC_PACKS = ("schema", "statistics", "patterns", "quality")


def _read_column_selection(columns: Any) -> dict[str, Any]:
    """Read `analysis_settings.columns` as the Rust `ColumnSelection`."""
    selection = columns.get("selection") if isinstance(columns, dict) else None
    if selection == "all":
        return {"selection": "all"}
    names = columns.get("names") if isinstance(columns, dict) else None
    if (
        selection == "listed"
        and isinstance(names, list)
        and all(isinstance(name, str) for name in names)
    ):
        return {"selection": "listed", "names": list(names)}
    raise ValueError(
        "from_dict(): 'analysis_settings.columns' must be {'selection': 'all'} or "
        f"{{'selection': 'listed', 'names': [...]}}, got {columns!r}."
    )


def _read_temporal_pairs(pairs: Any) -> list[dict[str, str]]:
    """Read `analysis_settings.temporal_pairs` as the Rust `TemporalPair` list."""
    if isinstance(pairs, list) and all(
        isinstance(pair, dict)
        and isinstance(pair.get("start"), str)
        and isinstance(pair.get("end"), str)
        for pair in pairs
    ):
        return [{"start": pair["start"], "end": pair["end"]} for pair in pairs]
    raise ValueError(
        "from_dict(): 'analysis_settings.temporal_pairs' must be a list of "
        f"{{'start': str, 'end': str}}, got {pairs!r}."
    )


def _read_analysis_settings(document: dict[str, Any]) -> dict[str, Any] | None:
    """Read `analysis_settings` as the Rust reader reads `AnalysisSettings`.

    A missing key is a document written before dataprof recorded it, so the
    settings are unknown: None, never the defaults. Unknown settings from a
    later writer are ignored; a malformed or missing `pattern_locale` or
    `columns` is an error, as it is in Rust. `metric_packs` and
    `temporal_pairs` are absent before 0.14 and stay absent; present, the
    first must be a list of pack names and the second a list of
    `{"start", "end"}` column pairs.
    """
    if "analysis_settings" not in document:
        return None
    settings = document["analysis_settings"]
    if not isinstance(settings, dict):
        raise ValueError(f"from_dict(): 'analysis_settings' must be a mapping, got {settings!r}.")
    locale = settings.get("pattern_locale")
    if locale not in _PATTERN_LOCALES:
        raise ValueError(
            "from_dict(): 'analysis_settings.pattern_locale' must be one of "
            f"{', '.join(_PATTERN_LOCALES)}, got {locale!r}."
        )
    read = {"pattern_locale": locale, "columns": _read_column_selection(settings.get("columns"))}
    if "metric_packs" in settings:
        packs = settings["metric_packs"]
        if not isinstance(packs, list) or any(pack not in _METRIC_PACKS for pack in packs):
            raise ValueError(
                "from_dict(): 'analysis_settings.metric_packs' must be a list of "
                f"{', '.join(_METRIC_PACKS)}, got {packs!r}."
            )
        read["metric_packs"] = list(packs)
    if "temporal_pairs" in settings:
        read["temporal_pairs"] = _read_temporal_pairs(settings["temporal_pairs"])
    if "unique_count_exact_limits" in settings:
        limits = settings["unique_count_exact_limits"]
        if not isinstance(limits, dict) or any(
            not isinstance(name, str) or type(limit) is not int or not 0 <= limit <= _USIZE_MAX
            for name, limit in limits.items()
        ):
            raise ValueError(
                "from_dict(): 'analysis_settings.unique_count_exact_limits' "
                "must map column names to unsigned integer limits."
            )
        if limits:
            read["unique_count_exact_limits"] = dict(sorted(limits.items()))
    if "unique_keys" in settings:
        keys = settings["unique_keys"]
        if (
            not isinstance(keys, dict)
            or not _is_count(keys.get("exact_limit"))
            or not isinstance(keys.get("groups"), list)
            or not all(_is_key_columns(group) for group in keys["groups"])
        ):
            raise ValueError(
                "from_dict(): 'analysis_settings.unique_keys' needs groups and a limit."
            )
        read["unique_keys"] = {
            "groups": [list(group) for group in keys["groups"]],
            "exact_limit": keys["exact_limit"],
        }
    return read


def _read_generator(document: dict[str, Any]) -> dict[str, Any] | None:
    """Read `generator` as the Rust reader reads `ReportGenerator`.

    A missing key is a document written before dataprof recorded it: None.
    `commit` and `dirty` are absent where the build did not record them; an
    explicit null or a value of the wrong type is an error, as it is in Rust.
    Unknown fields from a later writer are ignored.
    """
    if "generator" not in document:
        return None
    generator = document["generator"]
    if not isinstance(generator, dict):
        raise ValueError(f"from_dict(): 'generator' must be a mapping, got {generator!r}.")
    version = generator.get("version")
    if not isinstance(version, str):
        raise ValueError(f"from_dict(): 'generator.version' must be a string, got {version!r}.")
    read: dict[str, Any] = {"version": version}
    for name, kind, expected in (("commit", str, "a string"), ("dirty", bool, "a boolean")):
        if name not in generator:
            continue
        value = generator[name]
        if not isinstance(value, kind):
            raise ValueError(f"from_dict(): 'generator.{name}' must be {expected}, got {value!r}.")
        read[name] = value
    return read


def _read_source_identity(document: dict[str, Any]) -> dict[str, Any] | None:
    """Read `source_identity` as the Rust reader reads `SourceIdentity`.

    A missing key records nothing: None. `version` and `http` are absent where
    none were recorded; an explicit null or a value of the wrong type is an
    error, as it is in Rust. Members from a later writer are ignored.
    """
    if "source_identity" not in document:
        return None
    identity = document["source_identity"]
    if not isinstance(identity, dict):
        raise ValueError(f"from_dict(): 'source_identity' must be a mapping, got {identity!r}.")
    read: dict[str, Any] = {}
    if "version" in identity:
        version = identity["version"]
        if not isinstance(version, str):
            raise ValueError(
                f"from_dict(): 'source_identity.version' must be a string, got {version!r}."
            )
        read["version"] = version
    if "http" in identity:
        http = identity["http"]
        if not isinstance(http, dict):
            raise ValueError(
                f"from_dict(): 'source_identity.http' must be a mapping, got {http!r}."
            )
        if "pinned" not in http or not isinstance(http["pinned"], bool):
            raise ValueError(
                "from_dict(): 'source_identity.http.pinned' must be a boolean, "
                f"got {http.get('pinned')!r}."
            )
        read_http: dict[str, Any] = {"pinned": http["pinned"]}
        for field in ("etag", "last_modified"):
            if field in http:
                value = http[field]
                if not isinstance(value, str):
                    raise ValueError(
                        f"from_dict(): 'source_identity.http.{field}' must be a string, "
                        f"got {value!r}."
                    )
                read_http[field] = value
        read["http"] = read_http
    if "content_sha256" in identity:
        digest = identity["content_sha256"]
        if not (
            isinstance(digest, str)
            and len(digest) == 64
            and all(ch in "0123456789abcdef" for ch in digest)
        ):
            raise ValueError(
                "from_dict(): 'source_identity.content_sha256' must be "
                f"64 lowercase hexadecimal digits, got {digest!r}."
            )
        read["content_sha256"] = digest
    return read


def _read_source_format(document: dict[str, Any]) -> str | None:
    """Read `source_format` as the Rust reader reads `Option<FileFormat>`.

    A missing key or an explicit null records nothing: a query or dataframe
    source, a stream that recorded no format, or a summary written before
    0.14. A format this build does not name is kept as written, as Rust keeps
    it; anything but a string is an error.
    """
    value = document.get("source_format")
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"from_dict(): 'source_format' must be a string, got {value!r}.")
    return value


def _read_columns_declared(document: dict[str, Any]) -> bool | None:
    """Read `columns_declared` as the Rust reader reads `Option<bool>`."""
    value = document.get("columns_declared")
    if value is not None and not isinstance(value, bool):
        raise ValueError(f"from_dict(): 'columns_declared' must be a bool, got {value!r}.")
    return value


def _read_csv_metadata(document: dict[str, Any]) -> dict[str, Any] | None:
    """Read `csv_metadata` as the Rust reader reads `CsvSourceMetadata`.

    A missing key records nothing: None, a source that is not CSV or a
    document written before dataprof recorded it. An explicit null is read as
    absent, for the object and for its optional members, as serde reads an
    `Option` (#1215 review). A malformed value is an error; members from a
    later writer are ignored.
    """
    metadata = document.get("csv_metadata")
    if metadata is None:
        return None
    if not isinstance(metadata, dict) or not isinstance(metadata.get("delimiter"), str):
        raise ValueError(
            "from_dict(): 'csv_metadata' must be a mapping with a string 'delimiter', "
            f"got {metadata!r}."
        )
    read: dict[str, Any] = {"delimiter": metadata["delimiter"]}
    encoding = metadata.get("encoding")
    if encoding is not None:
        if not isinstance(encoding, str) or encoding not in ("utf-8", "latin-1", "windows-1252"):
            raise ValueError(
                "from_dict(): 'csv_metadata.encoding' must be 'utf-8', 'latin-1', "
                f"or 'windows-1252', got {encoding!r}."
            )
        read["encoding"] = encoding
    detection = metadata.get("delimiter_detection")
    if detection is None:
        return read
    if (
        not isinstance(detection, dict)
        or not isinstance(detection.get("delimiter"), str)
        or not _is_count(detection.get("header_fields"))
    ):
        raise ValueError(
            "from_dict(): 'csv_metadata.delimiter_detection' must be a mapping with a "
            f"string 'delimiter' and a count 'header_fields', got {detection!r}."
        )
    detected: dict[str, Any] = {
        "delimiter": detection["delimiter"],
        "header_fields": detection["header_fields"],
    }
    for name in ("runner_up", "unlisted_delimiter"):
        if detection.get(name) is not None:
            if not isinstance(detection[name], str):
                raise ValueError(
                    f"from_dict(): 'csv_metadata.delimiter_detection.{name}' must be a "
                    f"string, got {detection[name]!r}."
                )
            detected[name] = detection[name]
    read["delimiter_detection"] = detected
    return read


def _is_strict_json_value(value: Any) -> bool:
    if value is None or isinstance(value, (bool, int, float, str)):
        return not isinstance(value, float) or math.isfinite(value)
    if isinstance(value, list):
        return all(_is_strict_json_value(item) for item in value)
    if isinstance(value, dict):
        return all(isinstance(k, str) and _is_strict_json_value(v) for k, v in value.items())
    return False


def _read_null_tokens(value: Any) -> str | dict[str, Any]:
    if not _is_strict_json_value(value):
        raise ValueError(
            "from_dict(): 'metric_semantics.null_tokens' must be a JSON string or object, "
            f"got {value!r}."
        )
    encoded = json.dumps(value, allow_nan=False)
    try:
        canonical = _decode_null_tokens_json(encoded)
    except ValueError as exc:
        raise ValueError(f"from_dict(): {exc}") from exc
    return json.loads(canonical)


def _read_metric_semantics(document: dict[str, Any]) -> dict[str, str | dict[str, Any]] | None:
    """Read `metric_semantics` as the Rust reader reads `MetricSemantics`.

    A missing key is a document written before dataprof recorded it, so its
    definitions are unknown: None, never the current ones. Unknown definition
    names from a later writer are ignored; a malformed value is an error.
    """
    if "metric_semantics" not in document:
        return None
    semantics = document["metric_semantics"]
    if not isinstance(semantics, dict):
        raise ValueError(f"from_dict(): 'metric_semantics' must be a mapping, got {semantics!r}.")
    read: dict[str, str | dict[str, Any]] = {}
    for name, allowed in _METRIC_SEMANTICS.items():
        if name not in semantics:
            continue
        value = semantics[name]
        if allowed is None:
            read[name] = _read_null_tokens(value)
            continue
        if value not in allowed:
            raise ValueError(
                f"from_dict(): 'metric_semantics.{name}' must be one of "
                f"{', '.join(allowed)}, got {value!r}."
            )
        read[name] = value
    return read


def _is_key_columns(value: Any) -> bool:
    return isinstance(value, list) and all(isinstance(column, str) for column in value)


def _read_composite_keys(document: dict[str, Any]) -> list[dict[str, Any]] | None:
    if "composite_keys" not in document:
        return None
    keys = document["composite_keys"]
    if not _is_list_of_mappings(keys):
        raise ValueError("from_dict(): 'composite_keys' must be a list of mappings.")
    result = []
    for item in keys:
        record: dict[str, Any] = {
            "columns": list(
                _read_required_key_field(item, "columns", "column names", _is_key_columns)
            ),
            "is_exact": _read_required_key_field(item, "is_exact", "a boolean", _is_bool),
            "sample_repeated_keys": [
                list(row)
                for row in _read_required_key_field(
                    item,
                    "sample_repeated_keys",
                    "a list of string or null tuples",
                    lambda value: (
                        isinstance(value, list)
                        and all(
                            isinstance(row, list)
                            and all(cell is None or isinstance(cell, str) for cell in row)
                            for row in value
                        )
                    ),
                )
            ],
        }
        for field in (
            "rows_counted",
            "rows_skipped_all_null",
            "distinct_keys",
            "repeated_rows",
            "distinct_repeated_keys",
        ):
            record[field] = _read_required_key_field(item, field, "a count", _is_count)
        if "slash_order_conflict" in item and _read_required_key_field(
            item, "slash_order_conflict", "a boolean", _is_bool
        ):
            record["slash_order_conflict"] = True
        if item.get("repeat_survives_slash_order") is not None:
            record["repeat_survives_slash_order"] = _read_required_key_field(
                item, "repeat_survives_slash_order", "a boolean", _is_bool
            )
        result.append(record)
    return result


def _read_required_key_field(item: dict[str, Any], field: str, expected: str, accepts: Any) -> Any:
    path = f"composite_keys entry.{field}"
    if field not in item:
        raise ValueError(f"from_dict(): missing {path!r}.")
    return _read_field(item, field, path, expected, accepts, None)


def _report_from_dict(document: dict[str, Any]) -> _ReportView:
    execution = document.get("execution") or {}
    values = dict(execution)
    # Flat summaries deliberately omit identity; additive unknown keys cannot
    # turn a summary into a canonical report.
    values["id"] = None
    values["timestamp"] = None
    values["source"] = document.get("source")
    values["source_type"] = document.get("source_type")
    values["source_format"] = _read_source_format(document)
    values["columns_declared"] = _read_columns_declared(document)
    # Flat summaries carry no `data_source`, so file mtime is not recorded;
    # additive unknown keys cannot spoof it.
    values["modified_at"] = None
    # Only these additive fields have legacy defaults. Unknown measurements
    # stay absent; in particular an unknown history is not an empty history.
    values["ragged_row_count"] = _read_field(
        execution,
        "ragged_row_count",
        "execution.ragged_row_count",
        "a non-negative integer",
        _is_count,
        None,
    )
    # Absent means a pre-0.10 document, written before versioning. Callers
    # that must not read a defaulted field as a measurement branch on it.
    values["schema_version"] = document.get("schema_version", 0)
    values["sampling_applied"] = _read_field(
        execution,
        "sampling_applied",
        "execution.sampling_applied",
        "a boolean",
        _is_bool,
        False,
    )
    # The accessor keeps its False default, but the summary the gate reads
    # must not state it: unknown sampling is not "not sampled" (#1236).
    values["sampling_applied_recorded"] = "sampling_applied" in execution
    values["semantic_hint_bindings"] = list(
        _read_field(
            document,
            "semantic_hint_bindings",
            "semantic_hint_bindings",
            "a list of mappings",
            _is_list_of_mappings,
            [],
        )
    )
    values["metric_semantics"] = _read_metric_semantics(document)
    values["struct_parent_null_columns"] = sorted(
        set(
            _read_field(
                document,
                "struct_parent_null_columns",
                "struct_parent_null_columns",
                "a list of strings",
                lambda value: value is not None and _is_optional_list_of_strings(value),
                [],
            )
        )
    )
    values["analysis_settings"] = _read_analysis_settings(document)
    values["composite_keys"] = _read_composite_keys(document)
    values["generator"] = _read_generator(document)
    values["source_identity"] = _read_source_identity(document)
    values["csv_metadata"] = _read_csv_metadata(document)
    quality = _read_field(
        document,
        "quality",
        "quality",
        "a mapping or null",
        lambda value: value is None or isinstance(value, dict),
        None,
    )
    values["quality"] = _quality_accessor(quality) if quality is not None else None
    values["quality_score"] = (
        values["quality"].get("overall_quality_score") if values["quality"] is not None else None
    )
    values["quality_exact_dimensions"] = (
        _read_field(
            quality,
            "exact_dimensions",
            "quality.exact_dimensions",
            "a list of strings or null",
            _is_optional_list_of_strings,
            None,
        )
        if quality is not None
        else None
    )
    values["quality_sampled_dimensions"] = (
        _read_field(
            quality,
            "sampled_dimensions",
            "quality.sampled_dimensions",
            "a list of strings or null",
            _is_optional_list_of_strings,
            None,
        )
        if quality is not None
        else None
    )
    # Written only when non-empty, so absence reads as "none": the sampled
    # components whose sampling stays out of the score.
    values["quality_diagnostic_sampled_dimensions"] = (
        _read_field(
            quality,
            "diagnostic_sampled_dimensions",
            "quality.diagnostic_sampled_dimensions",
            "a list of strings or null",
            _is_optional_list_of_strings,
            None,
        )
        if quality is not None
        else None
    )
    values["quality_score_bounds"] = (
        _read_field(
            quality,
            "score_bounds",
            "quality.score_bounds",
            "a mapping or null",
            lambda value: value is None or isinstance(value, dict),
            None,
        )
        if quality is not None
        else None
    )
    # Absent before 0.14: which columns the value checks skipped is then
    # unknown, never "none" (#1134). An explicit null is malformed.
    values["quality_columns_without_value_checks"] = (
        [
            {"column": entry["column"], "reason": entry["reason"]}
            for entry in _read_field(
                quality,
                "columns_without_value_checks",
                "quality.columns_without_value_checks",
                "a list of {column, reason} mappings",
                _is_columns_without_value_checks,
                None,
            )
        ]
        if quality is not None and "columns_without_value_checks" in quality
        else None
    )
    values["quality_status"], values["quality_error"] = _read_quality_status(
        document.get("quality_status", _MISSING), values["quality"] is not None
    )
    values["column_profiles"] = [
        _column_accessor(column, f"columns[{index}]")
        for index, column in enumerate(document.get("columns", []))
    ]
    return _ReportView(_MappingAccessor(values))
