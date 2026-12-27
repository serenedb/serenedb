////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "network/http/es/aggregations.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <absl/time/time.h>

#include <algorithm>
#include <cmath>
#include <iresearch/main/query_result.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <limits>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <utility>

#include "connector/functions/es_common.hpp"
#include "connector/functions/es_date_math.hpp"
#include "connector/functions/es_number.hpp"
#include "network/http/common.hpp"
#include "network/http/es/common.hpp"
#include "network/http/es/histogram.hpp"
#include "network/http/es/lucene_regexp.hpp"
#include "network/http/result_texts.hpp"

namespace sdb::network::http::es {
namespace {

constexpr std::string_view kOtherAggregations[] = {
  "adjacency_matrix",
  "auto_date_histogram",
  "avg_bucket",
  "boxplot",
  "bucket_correlation",
  "bucket_count_ks_test",
  "bucket_script",
  "bucket_selector",
  "bucket_sort",
  "categorize_text",
  "change_point",
  "children",
  "composite",
  "cumulative_cardinality",
  "cumulative_sum",
  "derivative",
  "diversified_sampler",
  "extended_stats_bucket",
  "frequent_item_sets",
  "geo_bounds",
  "geo_centroid",
  "geo_distance",
  "geo_line",
  "geohash_grid",
  "geohex_grid",
  "geotile_grid",
  "global",
  "inference",
  "ip_prefix",
  "ip_range",
  "matrix_stats",
  "max_bucket",
  "median_absolute_deviation",
  "min_bucket",
  "moving_fn",
  "moving_percentiles",
  "multi_terms",
  "nested",
  "normalize",
  "parent",
  "percentile_ranks",
  "percentiles_bucket",
  "random_sampler",
  "rare_terms",
  "rate",
  "reset_tracking",
  "reverse_nested",
  "sampler",
  "scripted_metric",
  "serial_diff",
  "significant_terms",
  "significant_text",
  "stats_bucket",
  "string_stats",
  "sum_bucket",
  "t_test",
  "time_series",
  "top_hits",
  "top_metrics",
  "variable_width_histogram",
  "weighted_avg",
};

void ReadAggregationFilters(JsonValue value, const Scope& scope,
                            Aggregation& agg) {
  bool keyed = true;
  bool other = true;
  bool other_given = false;
  for (auto entry : Object(value, "filters")) {
    const auto key = Key(entry);
    auto param = Value(entry);
    const auto unknown = [&] {
      FailToken(param, absl::StrCat(agg.name, "]: [", key));
    };
    const auto type = Type(param, key);
    if (key == "filters" && type == simdjson::ondemand::json_type::object) {
      for (auto filter : Object(param, key)) {
        agg.filters.emplace_back(std::string{Key(filter)},
                                 ReadFilter(Value(filter), scope));
      }
      absl::c_stable_sort(agg.filters, [](const auto& lhs, const auto& rhs) {
        return lhs.key < rhs.key;
      });
    } else if (key == "filters" &&
               type == simdjson::ondemand::json_type::array) {
      agg.buckets = Aggregation::Buckets::kAnonymous;
      ForEachElement(param, key, [&](JsonValue filter) {
        agg.filters.emplace_back(std::string{}, ReadFilter(filter, scope));
      });
    } else if (key == "other_bucket" &&
               type == simdjson::ondemand::json_type::boolean) {
      other = Bool(param, key);
      other_given = true;
    } else if (key == "other_bucket_key" &&
               type == simdjson::ondemand::json_type::string) {
      agg.other = String(param, key);
    } else if (key == "keyed" &&
               type == simdjson::ondemand::json_type::boolean) {
      keyed = Bool(param, key);
    } else {
      unknown();
    }
  }
  if (agg.filters.empty()) {
    Fail("[filters] cannot be empty.");
  }
  if (!other) {
    agg.other.reset();
  } else if (other_given && !agg.other) {
    agg.other = "_other_";
  }
  if (!keyed && agg.buckets == Aggregation::Buckets::kKeyed) {
    agg.buckets = Aggregation::Buckets::kListed;
  }
}

// Elasticsearch takes a list of one without its brackets.
template<typename F>
void ForEachOrOnly(JsonValue value, std::string_view what, F&& f) {
  if (Type(value, what) == simdjson::ondemand::json_type::array) {
    ForEachElement(value, what, f);
  } else {
    f(value);
  }
}

std::vector<Aggregation::Order> ReadOrder(JsonValue value) {
  std::vector<Aggregation::Order> order;
  const auto read = [&](JsonValue entry) {
    // Elasticsearch takes the last one of an object.
    std::optional<Aggregation::Order> last;
    for (auto each : Object(entry, "order")) {
      std::string path{Key(each)};
      const auto direction = String(Value(each), path);
      const bool descending = absl::EqualsIgnoreCase(direction, "desc");
      if (!descending && !absl::EqualsIgnoreCase(direction, "asc")) {
        Fail(absl::StrCat("Unknown order direction [", direction, "]"),
             "parsing_exception");
      }
      last.emplace(std::move(path), descending);
    }
    if (last) {
      order.push_back(*std::move(last));
    }
  };
  ForEachOrOnly(value, "order", read);
  if (order.empty()) {
    Fail("Must specify at least one field for [order]", "parsing_exception");
  }
  return order;
}

// The include or exclude of a terms.
Aggregation::KeyTest ReadKeyTest(JsonValue value, const Field& field,
                                 bool excludes) {
  const std::string_view what = excludes ? "exclude" : "include";
  const auto type = Type(value, what);
  if (type == simdjson::ondemand::json_type::object) {
    Fail(absl::StrCat("[", what, "] of a partition is not supported yet"));
  }
  if (type == simdjson::ondemand::json_type::string) {
    if (field.kind != FieldKind::Keyword && field.kind != FieldKind::Unmapped) {
      Fail(absl::StrCat(
        "Aggregation cannot support regular expression style include/exclude "
        "settings on the field [",
        field.name, "] as they can only be applied to string fields. Use an ",
        "array of values for include/exclude clauses"));
    }
    return {.excludes = excludes,
            .regexp = true,
            .operand = SqlLiteral(RegexpToRe2(String(value, what), kRegexpAll,
                                              /*any_case=*/false))};
  }
  std::vector<std::string> values;
  ForEachElement(value, what, [&](JsonValue each) {
    auto literal = ValueLiteral(each, field);
    if (IsWhole(field.type) && literal.ends_with("::DOUBLE")) {
      Fail(absl::StrCat("[", what, "] with a fraction on the field [",
                        field.name, "] is not supported yet"));
    }
    values.push_back(std::move(literal));
  });
  return {.excludes = excludes, .operand = absl::StrJoin(values, ", ")};
}

int64_t ReadMinCount(JsonValue value, std::string_view name) {
  const auto count = Int(value, "min_doc_count");
  if (count < 0) {
    Fail(absl::StrCat("[minDocCount] must be greater than or equal to 0. ",
                      "Found [", count, "] in [", name, "]"));
  }
  return count;
}

bool ReadTermsParam(std::string_view key, JsonValue value, const Field& field,
                    Aggregation& agg) {
  if (key == "size") {
    agg.size = Int(value, key);
    if (agg.size <= 0) {
      Fail(absl::StrCat("[size] must be greater than 0. Found [", agg.size,
                        "] in [", agg.name, "]"));
    }
  } else if (key == "order") {
    agg.order = ReadOrder(value);
  } else if (key == "min_doc_count") {
    agg.min_count = ReadMinCount(value, agg.name);
    if (agg.min_count == 0) {
      Fail("[terms] with a [min_doc_count] of 0 is not supported yet");
    }
  } else if (key == "include" || key == "exclude") {
    agg.tests.push_back(ReadKeyTest(value, field, key == "exclude"));
  } else if (key == "shard_size" || key == "shard_min_doc_count") {
    Int(value, key);
  } else if (key == "collect_mode") {
    const auto mode = String(value, key);
    if (mode != "breadth_first" && mode != "depth_first") {
      Fail(absl::StrCat("no [collect_mode] found for value [", mode, "]"));
    }
  } else if (key == "execution_hint") {
    String(value, key);
  } else {
    return false;
  }
  return true;
}

void ReadKeyed(JsonValue value, Aggregation& agg) {
  agg.buckets = Bool(value, "keyed") ? Aggregation::Buckets::kKeyed
                                     : Aggregation::Buckets::kListed;
}

double Number(JsonValue value, std::string_view what) {
  const auto text = Text(value, what);
  double number = 0;
  if (!absl::SimpleAtod(text, &number) || !std::isfinite(number)) {
    Fail(absl::StrCat("[", what, "] must be a number, got [", text, "]"),
         "number_format_exception");
  }
  return number;
}

int64_t ToMillis(double value) {
  constexpr double kMost = 9.2e18;
  return static_cast<int64_t>(std::clamp(value, -kMost, kMost));
}

// Of a date in milliseconds.
double ReadBound(JsonValue value, const Field& field, const Histogram& of,
                 std::string_view what) {
  if (field.kind == FieldKind::Unmapped) {
    return 0;
  }
  if (field.kind != FieldKind::Date) {
    return Number(value, what);
  }
  if (Type(value, what) == simdjson::ondemand::json_type::number) {
    const auto millis = std::trunc(Number(value, what));
    if (!connector::EsDateFromEpochMs(ToMillis(millis))) {
      Fail(absl::StrCat("[", what, "] is out of the range of dates"));
    }
    return millis;
  }
  const auto date = connector::ReadEsQueryDate(
    String(value, what), field.format,
    {.clock = field.dates.clock, .zone = of.zone.get()});
  if (!date) {
    Fail(date.error(), "parse_exception");
  }
  return static_cast<double>(duckdb::Timestamp::GetEpochMs(date->first));
}

bool ReadHistogramParam(std::string_view key, JsonValue value,
                        const Field& field, Aggregation& agg) {
  const bool by_date = agg.kind == Aggregation::Kind::kDateHistogram;
  auto& histogram = agg.histogram;
  if (by_date && (key == "calendar_interval" || key == "fixed_interval")) {
    if (histogram.step != 0 || !histogram.unit.empty()) {
      Fail(
        "Cannot use [fixed_interval] with [calendar_interval] configuration "
        "option.");
    }
    const auto text = String(value, key);
    key == "calendar_interval" ? ReadCalendarInterval(text, histogram)
                               : ReadFixedInterval(text, histogram);
  } else if (!by_date && key == "interval") {
    histogram.interval = Number(value, key);
    if (histogram.interval <= 0) {
      Fail(absl::StrCat("[interval] must be >0 for histogram aggregation [",
                        agg.name, "]"));
    }
  } else if (by_date && key == "offset") {
    histogram.shift = ReadDateOffset(value);
  } else if (key == "offset") {
    histogram.offset = Number(value, key);
  } else if (key == "keyed") {
    ReadKeyed(value, agg);
  } else if (key == "order") {
    agg.order = ReadOrder(value);
  } else if (key == "min_doc_count") {
    agg.min_count = ReadMinCount(value, agg.name);
  } else if (key == "extended_bounds") {
    for (auto bound : Object(value, key)) {
      const auto name = Key(bound);
      if (name != "min" && name != "max") {
        Fail(absl::StrCat("unknown field [", name, "] in [extended_bounds]"));
      }
      auto limit = Value(bound);
      if (Type(limit, name) != simdjson::ondemand::json_type::null) {
        (name == "min" ? histogram.least : histogram.most) =
          ReadBound(limit, field, histogram, name);
      }
    }
    if (histogram.least && histogram.most &&
        *histogram.least > *histogram.most) {
      Fail(absl::StrCat("[extended_bounds.min][",
                        connector::EsDoubleText(*histogram.least),
                        "] cannot be greater than [extended_bounds.max][",
                        connector::EsDoubleText(*histogram.most),
                        "] for histogram aggregation [", agg.name, "]"));
    }
  } else {
    return false;
  }
  return true;
}

void ReadRanges(JsonValue value, const Field& field, Aggregation& agg) {
  ForEachOrOnly(value, "ranges", [&](JsonValue each) {
    auto& range = agg.ranges.emplace_back();
    for (auto entry : Object(each, "ranges")) {
      const auto key = Key(entry);
      auto end = Value(entry);
      if (key == "key") {
        range.key = Text(end, key);
      } else if (key != "from" && key != "to") {
        Fail(absl::StrCat("Unknown key [", key, "] in the [ranges] of [",
                          agg.name, "]"),
             "parsing_exception");
      } else if (Type(end, key) != simdjson::ondemand::json_type::null) {
        (key == "from" ? range.from : range.to) =
          ReadBound(end, field, agg.histogram, key);
      }
    }
  });
  static constexpr double kInfinity = std::numeric_limits<double>::infinity();
  absl::c_stable_sort(agg.ranges, [](const auto& lhs, const auto& rhs) {
    const auto ends = [&](const Aggregation::Range& range) {
      return std::pair{range.from.value_or(-kInfinity),
                       range.to.value_or(kInfinity)};
    };
    return ends(lhs) < ends(rhs);
  });
}

bool ReadRangeParam(std::string_view key, JsonValue value, const Field& field,
                    Aggregation& agg) {
  if (key == "ranges") {
    ReadRanges(value, field, agg);
  } else if (key == "keyed") {
    ReadKeyed(value, agg);
  } else {
    return false;
  }
  return true;
}

bool ReadPercentilesParam(std::string_view key, JsonValue value,
                          Aggregation& agg) {
  if (key == "percents") {
    agg.percents.clear();
    ForEachOrOnly(value, key, [&](JsonValue each) {
      const auto percent = Number(each, key);
      if (percent < 0 || percent > 100) {
        Fail(absl::StrCat("percent must be in [0,100], got [",
                          connector::EsDoubleText(percent), "]: [", agg.name,
                          "]"));
      }
      if (absl::c_linear_search(agg.percents, percent)) {
        Fail(absl::StrCat("percent [", connector::EsDoubleText(percent),
                          "] has been specified twice: [", agg.name, "]"));
      }
      agg.percents.push_back(percent);
    });
    if (agg.percents.empty()) {
      Fail(absl::StrCat("[percents] must not be empty: [", agg.name, "]"));
    }
    absl::c_sort(agg.percents);
  } else if (key == "keyed") {
    ReadKeyed(value, agg);
  } else if (key == "tdigest") {
    // How exact an estimate is, and these are no estimates.
    Object(value, key);
  } else {
    return false;
  }
  return true;
}

bool ReadParam(std::string_view key, JsonValue value, const Field& field,
               Aggregation& agg) {
  switch (agg.kind) {
    case Aggregation::Kind::kTerms:
      return ReadTermsParam(key, value, field, agg);
    case Aggregation::Kind::kHistogram:
    case Aggregation::Kind::kDateHistogram:
      return ReadHistogramParam(key, value, field, agg);
    case Aggregation::Kind::kRange:
      return ReadRangeParam(key, value, field, agg);
    case Aggregation::Kind::kPercentiles:
      return ReadPercentilesParam(key, value, agg);
    case Aggregation::Kind::kCardinality:
      // How exact an estimate is; ours is the same for all numbers of values.
      return key == "precision_threshold" && Int(value, key) >= 0;
    case Aggregation::Kind::kExtendedStats:
      if (key != "sigma") {
        return false;
      }
      agg.sigma = Number(value, key);
      if (agg.sigma < 0) {
        Fail(absl::StrCat("[sigma] must be greater than or equal to 0. Found [",
                          connector::EsDoubleText(agg.sigma), "] in [",
                          agg.name, "]"));
      }
      return true;
    default:
      return false;
  }
}

void CheckHistogram(Aggregation& agg, const Field& field) {
  const auto& histogram = agg.histogram;
  if (agg.kind == Aggregation::Kind::kHistogram) {
    if (field.kind == FieldKind::Date || field.kind == FieldKind::Boolean) {
      Fail(absl::StrCat("[histogram] on the field [", field.name, "] of type [",
                        field.type, "] is not supported yet"));
    }
    if (histogram.interval == 0) {
      Fail("interval must be positive, got: 0.0");
    }
  } else if (histogram.step == 0 && histogram.unit.empty()) {
    Fail("Invalid interval specified, must be non-null and non-empty");
  }
  if (agg.min_count == 0 &&
      absl::c_any_of(agg.order, [](const Aggregation::Order& order) {
        return order.path != "_key";
      })) {
    Fail(absl::StrCat("[", agg.type, "] with an [order] by anything but [_key]",
                      " needs a [min_doc_count] above 0"));
  }
}

// Those that take a field without a mapping for a keyword.
bool IsOfAnyValue(Aggregation::Kind kind) {
  return kind == Aggregation::Kind::kTerms ||
         kind == Aggregation::Kind::kValueCount ||
         kind == Aggregation::Kind::kCardinality;
}

// Of a field as SQL.
std::string AggregatedColumn(const Aggregation& agg, const Field& field) {
  if (field.kind == FieldKind::Unmapped) {
    return IsOfAnyValue(agg.kind)                          ? "NULL::VARCHAR"
           : agg.kind == Aggregation::Kind::kDateHistogram ? "NULL::TIMESTAMP"
                                                           : "NULL::DOUBLE";
  }
  // Elasticsearch aggregates them by the millisecond.
  return IsNanos(field) ? absl::StrCat("make_timestamp_ms(epoch_ns(", field.sql,
                                       ") // 1000000)")
                        : ValueSql(field);
}

// The parameters of an aggregation on a field.
void ReadFieldAggregation(JsonValue value, const Scope& scope,
                          Aggregation& agg) {
  auto params = Object(value, agg.type);
  // The other parameters are read by the type of the field.
  std::string format;
  const bool by_date = agg.kind == Aggregation::Kind::kDateHistogram;
  const bool has_zone = by_date || agg.type == "date_range";
  const bool is_histogram =
    by_date || agg.kind == Aggregation::Kind::kHistogram;
  for (auto param : params) {
    const auto key = Key(param);
    if (key == "field") {
      agg.field = String(Value(param), key);
    } else if (key == "format") {
      format = String(Value(param), key);
    } else if (has_zone && key == "time_zone") {
      agg.histogram.zone = ReadZone(Value(param));
    } else if (by_date && key == "extended_bounds") {
      agg.min_count = 0;
    }
  }
  if (agg.field.empty()) {
    Fail(absl::StrCat("aggregation [", agg.name, "] requires a field"));
  }
  const bool counts_missing = agg.kind == Aggregation::Kind::kMissing;
  if (counts_missing && agg.field.starts_with('_')) {
    Fail(absl::StrCat("[missing] on the field [", agg.field,
                      "] is not supported yet"));
  }
  auto field = SortableField(scope.fields, agg.field);
  field.dates = scope.dates;
  if (!format.empty()) {
    if (field.kind != FieldKind::Date && field.kind != FieldKind::Unmapped) {
      Fail(absl::StrCat("[format] on the field [", agg.field, "] of type [",
                        field.type, "] is not supported yet"));
    }
    ParseFormat(format);
    field.format = format;
  }
  agg.format = field.format;
  agg.column = AggregatedColumn(agg, field);
  if (field.kind == FieldKind::Unmapped && IsOfAnyValue(agg.kind)) {
    field.kind = FieldKind::Keyword;
  }
  if (is_histogram) {
    agg.buckets = Aggregation::Buckets::kListed;
    agg.min_count = by_date ? agg.min_count : 0;
  } else if (agg.kind == Aggregation::Kind::kRange) {
    agg.buckets = Aggregation::Buckets::kListed;
  } else if (agg.kind == Aggregation::Kind::kPercentiles) {
    agg.percents = {1, 5, 25, 50, 75, 95, 99};
  }
  if (params.reset().error() != simdjson::SUCCESS) {
    Fail("malformed query");
  }
  for (auto param : params) {
    const auto key = Key(param);
    if (key == "field" || key == "format" || (has_zone && key == "time_zone")) {
      continue;
    }
    if (key == "missing" && !counts_missing) {
      agg.missing = ValueLiteral(Value(param), field);
      continue;
    }
    if (!ReadParam(key, Value(param), field, agg)) {
      Fail(absl::StrCat("[", agg.type, "] parameter [", key,
                        "] is not supported yet"));
    }
  }
  if (is_histogram) {
    CheckHistogram(agg, field);
  }
  if (agg.kind == Aggregation::Kind::kRange && agg.ranges.empty()) {
    Fail(absl::StrCat("No [ranges] specified for the [", agg.name,
                      "] aggregation"));
  }
  if (agg.kind == Aggregation::Kind::kTerms && agg.order.empty()) {
    agg.order.emplace_back("_count", true);
  }
}

Aggregation::Kind ReadAggregationKind(std::string_view type) {
  using enum Aggregation::Kind;
  struct Named {
    std::string_view name;
    Aggregation::Kind kind;
  };
  static constexpr Named kKinds[] = {
    {"terms", kTerms},
    {"date_histogram", kDateHistogram},
    {"histogram", kHistogram},
    {"min", kMin},
    {"max", kMax},
    {"avg", kAvg},
    {"sum", kSum},
    {"value_count", kValueCount},
    {"cardinality", kCardinality},
    {"stats", kStats},
    {"missing", kMissing},
    {"filter", kFilter},
    {"filters", kFilters},
    {"range", kRange},
    {"date_range", kRange},
    {"extended_stats", kExtendedStats},
    {"percentiles", kPercentiles},
  };
  const auto found = absl::c_find_if(
    kKinds, [&](const Named& each) { return each.name == type; });
  if (found != std::end(kKinds)) {
    return found->kind;
  }
  if (absl::c_linear_search(kOtherAggregations, type)) {
    Fail(absl::StrCat("aggregation type [", type, "] is not supported yet"));
  }
  Fail(absl::StrCat("Unknown aggregation type [", type, "]"),
       "parsing_exception");
}

// A date_nanos is cut to milliseconds by its column.
std::string_view AggregatedType(std::string_view type) {
  return type == "date_nanos" ? "date" : type;
}

// Whether each value of the field gets a bucket.
bool HasKeys(const Aggregation& agg) {
  return agg.kind == Aggregation::Kind::kTerms ||
         agg.kind == Aggregation::Kind::kDateHistogram ||
         agg.kind == Aggregation::Kind::kHistogram;
}

void AppendMetricDate(sdb::utils::JsonBuilder& sb,
                      const connector::EsDateFormat& format, double value) {
  const auto ms = ToMillis(value);
  if (connector::EsDateFromEpochMs(ms)) {
    AppendDate(sb, format, ms);
    return;
  }
  const auto time = absl::FromUnixMillis(ms);
  const auto parts = absl::ToCivilSecond(time, absl::UTCTimeZone());
  sb.AppendRaw(absl::StrFormat(
    "\"%s%04d-%02d-%02dT%02d:%02d:%02d.%03dZ\"", ms < 0 ? "-" : "+",
    std::abs(parts.year()), parts.month(), parts.day(), parts.hour(),
    parts.minute(), parts.second(),
    absl::ToInt64Milliseconds(time -
                              absl::FromCivil(parts, absl::UTCTimeZone()))));
}

// The field as the number Elasticsearch computes with.
std::string NumberOf(std::string_view field, std::string_view type) {
  return type == "date"      ? absl::StrCat("epoch_ms(", field, ")")
         : type == "boolean" ? absl::StrCat("(", field, ")::INTEGER")
                             : std::string{field};
}

std::string Filtered(std::string_view call, std::string_view filter) {
  return filter.empty() ? std::string{call}
                        : absl::StrCat(call, " FILTER (", filter, ")");
}

// The function over the rows that pass the filter, which is SQL or empty. min
// and max find the value first, which the statistics may answer.
std::string MetricSql(Aggregation::Kind kind, std::string_view column,
                      std::string_view type, std::string_view filter) {
  const auto call = [&](std::string_view function, std::string_view argument) {
    return Filtered(absl::StrCat(function, "(", argument, ")"), filter);
  };
  switch (kind) {
    case Aggregation::Kind::kMin:
      return absl::StrCat(NumberOf(call("min", column), type), "::DOUBLE");
    case Aggregation::Kind::kMax:
      return absl::StrCat(NumberOf(call("max", column), type), "::DOUBLE");
    case Aggregation::Kind::kAvg:
      return absl::StrCat(call("avg", NumberOf(column, type)), "::DOUBLE");
    case Aggregation::Kind::kSum:
      return absl::StrCat("coalesce(", call("sum", NumberOf(column, type)),
                          "::DOUBLE, 0)");
    case Aggregation::Kind::kValueCount:
      return call("count", column);
    case Aggregation::Kind::kExtendedStats:
      return absl::StrCat(
        "coalesce(",
        call("sum", absl::StrCat(column, "::DOUBLE * ", column, "::DOUBLE")),
        "::DOUBLE, 0)");
    default:
      return call("approx_count_distinct", column);
  }
}

// One text of all of them: they share the memory for the values.
std::string PercentilesSql(std::string_view column, std::string_view type,
                           std::span<const double> percents,
                           std::string_view filter) {
  const auto shares =
    absl::StrJoin(percents, ", ", [](std::string* out, double percent) {
      absl::StrAppend(out, connector::EsShortText(percent / 100), "::DOUBLE");
    });
  const auto call = absl::StrCat("quantile_cont(", NumberOf(column, type),
                                 "::DOUBLE, [", shares, "])");
  return absl::StrCat("array_to_string(", Filtered(call, filter), ", ',')");
}

constexpr size_t kNone = std::numeric_limits<size_t>::max();
constexpr size_t kMaxBuckets = 65536;
constexpr size_t kMaxAggregates = 1000;

// Where the rows of a statement have the answer of an aggregation, for each
// bucket around it.
struct Slot {
  struct Bucket {
    size_t count = 0;  // an aggregate
    std::vector<Slot> aggs;
  };

  const Aggregation* agg = nullptr;
  std::string_view type;  // of the field in the mapping
  std::optional<connector::EsDateFormat> format;
  std::vector<size_t> values;  // of a metric, its aggregates
  size_t level = 0;            // of an aggregation by key
  // All buckets of an aggregation by key are like its only one here.
  std::vector<Bucket> buckets;
};

// The groups by the keys of an aggregation and of those around it, or all rows
// for no keys.
struct Level {
  const Aggregation* agg = nullptr;
  size_t parent = kNone;
  size_t depth = 0;  // how many keys lead to a bucket, 0 = no level by key
  size_t key = 0;    // the last of them, an input
  std::vector<size_t> keys;  // all of them, each input once
  size_t count = 0;
  std::string order;
  std::vector<size_t> aggregates;

  bool HasLimit() const {
    return agg && agg->kind == Aggregation::Kind::kTerms;
  }
};

std::string Input(size_t i) { return absl::StrCat("x", i); }
std::string Aggregate(size_t i) { return absl::StrCat("a", i); }
std::string Rank(size_t depth) { return absl::StrCat("i", depth); }

std::string Inputs(std::span<const size_t> inputs) {
  return absl::StrJoin(inputs, ", ", [](std::string* out, size_t input) {
    absl::StrAppend(out, Input(input));
  });
}

std::string Ranks(size_t depth) {
  return absl::StrJoin(
    std::views::iota(size_t{0}, depth), ", ",
    [](std::string* out, size_t i) { absl::StrAppend(out, Rank(i)); });
}

std::string Aggregates(const Level& level) {
  auto aggregates = level.aggregates;
  absl::c_sort(aggregates);
  aggregates.erase(std::ranges::unique(aggregates).begin(), aggregates.end());
  return absl::StrJoin(aggregates, ", ", [](std::string* out, size_t i) {
    absl::StrAppend(out, Aggregate(i));
  });
}

// What the include and exclude of a terms say about its key.
std::vector<std::string> KeyTests(const Level& level) {
  const auto key = Input(level.key);
  std::vector<std::string> tests;
  for (const auto& [excludes, regexp, operand] : level.agg->tests) {
    const auto test =
      regexp ? absl::StrCat("regexp_full_match(", key, ", ", operand, ")")
      : operand.empty() ? "FALSE"
                        : absl::StrCat("(", key, " IN (", operand, "))");
    tests.push_back(absl::StrCat(excludes ? "NOT " : "", test));
  }
  return tests;
}

// The last one is of extended_stats.
constexpr std::string_view kStatsNames[] = {"count", "min", "max",
                                            "avg",   "sum", "sum_of_squares"};

struct OrderValue {
  size_t aggregate;
  // Whether a bucket without a value is before the others.
  bool empty_first = false;
};

// What the path in an order leads to from a bucket: "filter>stats.max".
OrderValue FindOrderValue(const Slot::Bucket& bucket, std::string_view path) {
  const auto fail = [&](auto... reason) {
    Fail(
      absl::StrCat("Invalid aggregation order path [", path, "]. ", reason...));
  };
  const auto* around = &bucket;
  for (auto rest = path;;) {
    const auto end = rest.find('>');
    const bool last = end == std::string_view::npos;
    auto name = rest.substr(0, end);
    std::string_view part;
    if (const auto dot = name.find_last_of(".["); last && dot != name.npos) {
      part = name.substr(dot + 1);
      absl::ConsumeSuffix(&part, "]");
      name = name.substr(0, dot);
    }
    const auto slot = absl::c_find_if(
      around->aggs, [&](const Slot& each) { return each.agg->name == name; });
    if (slot == around->aggs.end()) {
      fail("Cannot find aggregation named [", name, "]");
    }
    const auto& agg = *slot->agg;
    const bool is_metric = !slot->values.empty();
    if (!is_metric && agg.kind != Aggregation::Kind::kFilter &&
        agg.kind != Aggregation::Kind::kMissing) {
      fail("Can't sort a [", agg.type, "] aggregation [", name, "]");
    }
    if (!last) {
      if (is_metric) {
        fail("Metrics aggregations cannot have sub-aggregations (at [", rest,
             "])");
      }
      around = &slot->buckets.front();
      rest.remove_prefix(end + 1);
      continue;
    }
    if (agg.kind == Aggregation::Kind::kPercentiles) {
      fail("Percentiles are not supported here yet");
    }
    if (agg.kind == Aggregation::Kind::kStats ||
        agg.kind == Aggregation::Kind::kExtendedStats) {
      const auto names = std::span{kStatsNames}.first(slot->values.size());
      const auto found = absl::c_find(names, part);
      if (found == names.end()) {
        fail("Missing or unknown value key [", part,
             "] of the multi-value metric aggregation [", name, "]");
      }
      return {slot->values[found - names.begin()], part == "max"};
    }
    const std::string_view only = is_metric ? "value" : "doc_count";
    if (!part.empty() && part != only) {
      fail("Unknown value key [", part, "] for the aggregation [", name,
           "]. Either use [", only, "] as key or drop the key all together");
    }
    return {is_metric ? slot->values.front() : slot->buckets.front().count,
            agg.kind == Aggregation::Kind::kMax};
  }
}

std::string OrderSql(const Aggregation& agg, const Slot::Bucket& bucket,
                     std::string_view key) {
  std::string sql;
  for (const auto& [path, descending] : agg.order) {
    if (path == "_key") {
      return absl::StrCat(sql, key, descending ? " DESC" : "");
    }
    const auto value = path == "_count" ? OrderValue{bucket.count}
                                        : FindOrderValue(bucket, path);
    absl::StrAppend(&sql, Aggregate(value.aggregate),
                    descending ? " DESC" : "");
    if (path != "_count") {
      absl::StrAppend(
        &sql, value.empty_first != descending ? " NULLS FIRST" : " NULLS LAST");
    }
    absl::StrAppend(&sql, ", ");
  }
  return absl::StrCat(sql, key);
}

// An aggregation with all those inside it as one statement that reads the
// documents once: every level is a grouping set, and the buckets of filters
// are filtered aggregates, since a document can be in several.
class Statement {
 public:
  Statement(const std::vector<SearchTarget>& targets, size_t position)
    : _all{targets}, _targets{Matching(targets)} {
    const auto& agg = targets.front().spec.aggs[position];
    if (!agg.field.empty() && agg.missing.empty() &&
        agg.kind != Aggregation::Kind::kMissing) {
      // Documents without the field change nothing: one index stands for all.
      const auto absent =
        absl::c_stable_partition(_targets, [&](const SearchTarget* target) {
          return !TypeIn(*target, agg.field).empty();
        });
      _is_empty = absent == _targets.begin();
      _targets.erase(_is_empty ? absent + 1 : absent, _targets.end());
    }
    for (const auto* target : _targets) {
      _roots.push_back(&target->spec.aggs[position]);
    }
    const auto& root = *_roots.front();
    if (HasKeys(root)) {
      _root = Add(_roots, kNone, {});
      return;
    }
    _levels.emplace_back();
    _narrows = root.kind == Aggregation::Kind::kMissing ||
               root.kind == Aggregation::Kind::kFilter;
    if (_narrows) {
      _root.agg = &root;
      _root.buckets.push_back(AddBucket(_roots, 0, {}));
    } else {
      _root = Add(_roots, 0, {});
    }
  }

  const Slot& Root() const { return _root; }
  const std::vector<Level>& Levels() const { return _levels; }

  std::string Sql() const {
    if (_levels.size() == 1) {
      const auto& level = _levels.front();
      if (level.depth == 0) {
        return Groups();
      }
      if (IsPlainCount(level)) {
        return CountSql(level);
      }
      return absl::StrCat("WITH g AS ",
                          _aggregates.size() > 1 ? "MATERIALIZED " : "", "(",
                          Groups(), ") ", OuterSql(level));
    }
    auto sql = absl::StrCat("WITH g AS MATERIALIZED (", Groups(), ")");
    std::string rows;
    size_t depth = 0;
    for (size_t i = 0; i < _levels.size(); ++i) {
      const auto& level = _levels[i];
      depth = std::max(depth, level.depth);
      absl::StrAppend(&sql, ", l", i, " AS (",
                      IsOuter(level) ? OuterSql(level) : InnerSql(level), ")");
      absl::StrAppend(&rows, i == 0 ? " " : " UNION ALL BY NAME ", "SELECT ", i,
                      "::BIGINT AS l, ");
      if (level.depth > 0) {
        absl::StrAppend(&rows, Ranks(level.depth), ", ", Input(level.key), ", ",
                        level.HasLimit() ? "t, " : "");
      }
      absl::StrAppend(&rows, Aggregates(level), " FROM l", i);
    }
    return absl::StrCat(sql, rows, " ORDER BY l, ", Ranks(depth), " LIMIT ",
                        kMaxBuckets + 1);
  }

 private:
  // The same aggregation in the request of every target.
  using Nodes = std::vector<const Aggregation*>;

  // The bits of grouping().
  static constexpr size_t kMaxKeys = 63;

  bool IsOuter(const Level& level) const { return level.depth <= 1; }

  template<typename Select>
  size_t AddInput(const Nodes& nodes, Select select) {
    std::vector<std::string> input;
    for (size_t i = 0; i < _targets.size(); ++i) {
      input.push_back(select(*_targets[i], *nodes[i]));
    }
    const auto same = absl::c_find(_inputs, input) - _inputs.begin();
    if (same == std::ssize(_inputs)) {
      _inputs.push_back(std::move(input));
    }
    return same;
  }

  // The one that knows the type of the field to read the parameters by.
  const Aggregation& Typed(const Nodes& nodes) const {
    for (size_t i = 0; i < nodes.size(); ++i) {
      if (!TypeIn(*_targets[i], nodes[i]->field).empty()) {
        return *nodes[i];
      }
    }
    return *nodes.front();
  }

  size_t AddField(const Nodes& nodes, const Aggregation& typed,
                  const FieldColumn& common) {
    const auto kind = typed.kind;
    const bool by_date = kind == Aggregation::Kind::kDateHistogram;
    const bool is_histogram = by_date || kind == Aggregation::Kind::kHistogram;
    const bool is_root = nodes == _roots;
    const bool is_above = is_histogram && is_root && _targets.size() > 1;
    const bool several = _all.size() > 1;
    const auto cast = several && kind == Aggregation::Kind::kValueCount
                        ? std::string_view{"VARCHAR"}
                        : common.cast;
    const auto select = [&](const SearchTarget& target,
                            const Aggregation& agg) -> std::string {
      const auto column =
        !common.type.empty() && TypeIn(target, agg.field).empty()
          ? "NULL"
          : Cast(agg.column, cast);
      const auto value = typed.missing.empty()
                           ? column
                           : absl::StrCat("coalesce(", column, ", ",
                                          Cast(typed.missing, cast), ")");
      // Of the field itself, so that the scan can use it.
      if (is_root && HasKeys(typed) && !is_above) {
        _present.push_back(absl::StrCat(value, " IS NOT NULL"));
      }
      return is_histogram && !is_above ? typed.histogram.KeySql(value) : value;
    };
    const auto input = AddInput(nodes, select);
    if (!is_above) {
      return input;
    }
    _key_above = typed.histogram.KeySql(Input(input));
    _inputs.emplace_back();
    return _inputs.size() - 1;
  }

  size_t AddAggregate(size_t level, std::string sql) {
    // Equal ones too, each is a number in the answer.
    if (++_asked > kMaxAggregates) {
      Fail(absl::StrCat("an aggregation with more than ", kMaxAggregates,
                        " counts and metrics in the buckets of its filters is "
                        "not supported yet"));
    }
    const auto it =
      _aggregates.try_emplace(std::move(sql), _aggregates.size()).first;
    _levels[level].aggregates.push_back(it->second);
    return it->second;
  }

  Slot::Bucket AddBucket(const Nodes& nodes, size_t level,
                         std::string_view filter) {
    Slot::Bucket bucket{.count =
                          AddAggregate(level, Filtered("count(*)", filter))};
    for (size_t i = 0; i < nodes.front()->aggs.size(); ++i) {
      auto inner = nodes;
      for (auto& node : inner) {
        node = &node->aggs[i];
      }
      bucket.aggs.push_back(Add(inner, level, filter));
    }
    return bucket;
  }

  // filter = of the buckets around it.
  Slot Add(const Nodes& nodes, size_t level, std::string_view filter) {
    const auto& agg = Typed(nodes);
    Slot slot{.agg = &agg};
    if (agg.kind == Aggregation::Kind::kMissing || !agg.filters.empty()) {
      AddFilters(nodes, level, filter, slot);
      return slot;
    }
    const auto common = FindColumn(_all, agg.field);
    // They were read without a type.
    if (common.type.empty() && (!agg.ranges.empty() || agg.histogram.least ||
                                agg.histogram.most || agg.missing == "NULL")) {
      Fail(absl::StrCat("[", agg.type, "] with these parameters on the field [",
                        agg.field,
                        "] is not supported yet, as no index has the field"));
    }
    slot.type = AggregatedType(common.type);
    if (slot.type == "date") {
      slot.format.emplace(agg.format);
    }
    const auto input = AddField(nodes, agg, common);
    if (agg.kind == Aggregation::Kind::kRange) {
      AddRanges(nodes, level, filter, Input(input), slot);
      return slot;
    }
    if (HasKeys(agg)) {
      AddLevel(nodes, level, filter, input, slot);
      return slot;
    }
    // A metric on its own reads one index as it is.
    const auto column = [&] {
      if (_is_empty || _targets.size() > 1 || nodes != _roots) {
        return Input(input);
      }
      auto sql = std::move(_inputs.front().front());
      _inputs.clear();
      return sql;
    }();
    if (agg.kind == Aggregation::Kind::kPercentiles) {
      slot.values.push_back(AddAggregate(
        level, PercentilesSql(column, slot.type, agg.percents, filter)));
      return slot;
    }
    using enum Aggregation::Kind;
    static constexpr Aggregation::Kind kOfStats[] = {
      kValueCount, kMin, kMax, kAvg, kSum, kExtendedStats};
    const auto all = std::span{kOfStats};
    const auto kinds = agg.kind == kExtendedStats ? all
                       : agg.kind == kStats       ? all.first(all.size() - 1)
                                                  : std::span{&agg.kind, 1};
    for (const auto kind : kinds) {
      slot.values.push_back(
        AddAggregate(level, MetricSql(kind, column, slot.type, filter)));
    }
    return slot;
  }

  void AddLevel(const Nodes& nodes, size_t parent, std::string_view filter,
                size_t key, Slot& slot) {
    const bool is_new = !absl::c_linear_search(_keys, key);
    if (is_new && _keys.size() == kMaxKeys) {
      Fail(absl::StrCat("more than ", kMaxKeys,
                        " aggregations with a key per bucket inside one "
                        "another are not supported yet"));
    }
    if (is_new) {
      _keys.push_back(key);
    }
    slot.level = _levels.size();
    auto level = parent == kNone ? Level{} : _levels[parent];
    level.agg = slot.agg;
    level.parent = parent;
    level.key = key;
    ++level.depth;
    if (!absl::c_linear_search(level.keys, key)) {
      level.keys.push_back(key);
    }
    level.aggregates.clear();
    _levels.push_back(std::move(level));
    slot.buckets.push_back(AddBucket(nodes, slot.level, filter));
    _levels[slot.level].count = slot.buckets.front().count;
    _levels[slot.level].order =
      OrderSql(*slot.agg, slot.buckets.front(), Input(key));
  }

  Slot::Bucket AddBucketIf(const Nodes& nodes, size_t level,
                           std::string_view filter,
                           std::string_view condition) {
    return AddBucket(
      nodes, level,
      absl::StrCat(filter, filter.empty() ? "" : " AND ", condition));
  }

  void AddRanges(const Nodes& nodes, size_t level, std::string_view filter,
                 std::string_view input, Slot& slot) {
    const auto literal = [&](double end) {
      return slot.format
               ? absl::StrCat("make_timestamp_ms(", static_cast<int64_t>(end),
                              ")")
               : absl::StrCat(connector::EsShortText(end), "::DOUBLE");
    };
    for (const auto& [_, from, to] : slot.agg->ranges) {
      auto condition = absl::StrCat(input, " IS NOT NULL");
      if (from) {
        absl::StrAppend(&condition, " AND ", input, " >= ", literal(*from));
      }
      if (to) {
        absl::StrAppend(&condition, " AND ", input, " < ", literal(*to));
      }
      slot.buckets.push_back(AddBucketIf(nodes, level, filter, condition));
    }
  }

  void AddFilters(const Nodes& nodes, size_t level, std::string_view filter,
                  Slot& slot) {
    const auto& agg = *nodes.front();
    const auto add = [&](std::string_view condition) {
      slot.buckets.push_back(AddBucketIf(nodes, level, filter, condition));
    };
    if (agg.kind == Aggregation::Kind::kMissing) {
      add(Input(AddInput(nodes, [](const SearchTarget&, const auto& each) {
        return absl::StrCat("(", each.column, " IS NULL)");
      })));
      return;
    }
    std::string any;
    for (size_t i = 0; i < agg.filters.size(); ++i) {
      const auto flag = Input(
        AddInput(nodes, [&](const SearchTarget& target, const auto& each) {
          return absl::StrCat("coalesce(",
                              FilterCondition(target, each.filters[i].filter)
                                .Sql(Condition::Use::Filter),
                              ", FALSE)");
        }));
      add(flag);
      absl::StrAppend(&any, any.empty() ? "" : " OR ", flag);
    }
    if (agg.other) {
      add(absl::StrCat("NOT (", any, ")"));
    }
  }

  std::string Documents(size_t i) const {
    const auto& target = *_targets[i];
    if (_is_empty || !_present.empty()) {
      const Condition needed{_is_empty ? "FALSE" : _present[i]};
      return From(target, UseOf(target.spec), {&target.spec.where, &needed});
    }
    if (!_narrows) {
      return From(target);
    }
    const auto& root = *_roots[i];
    const auto narrowed = Condition::All(
      {target.spec.where,
       root.filters.empty()
         ? Condition{absl::StrCat(root.column, " IS NULL")}
         : FilterCondition(target, root.filters.front().filter)});
    return From(target, UseOf(target.spec), {&narrowed});
  }

  // Of every level, with the aggregates of all.
  std::string Groups() const {
    const auto keys = Inputs(_keys);
    std::string sql = "SELECT ";
    if (!keys.empty()) {
      absl::StrAppend(&sql, keys, ", ");
      if (_levels.size() > 1) {
        absl::StrAppend(&sql, "grouping(", keys, ") AS s, ");
      }
    }
    std::vector<std::string_view> aggregates(_aggregates.size());
    for (const auto& [aggregate, i] : _aggregates) {
      aggregates[i] = aggregate;
    }
    for (size_t i = 0; i < aggregates.size(); ++i) {
      absl::StrAppend(&sql, i == 0 ? "" : ", ", aggregates[i], " AS ",
                      Aggregate(i));
    }
    if (_targets.size() == 1 && _inputs.empty()) {
      return absl::StrCat(sql, Documents(0));
    }
    absl::StrAppend(&sql, " FROM (");
    if (!_key_above.empty()) {
      absl::StrAppend(&sql, "SELECT *, ", _key_above, " AS ",
                      Input(_keys.front()), " FROM (");
    }
    for (size_t i = 0; i < _targets.size(); ++i) {
      absl::StrAppend(&sql, i == 0 ? "" : " UNION ALL ", "SELECT ",
                      _inputs.empty() ? "1" : "");
      for (size_t j = 0; j < _inputs.size(); ++j) {
        if (_inputs[j].empty()) {
          continue;
        }
        absl::StrAppend(&sql, j == 0 ? "" : ", ", _inputs[j][i], " AS ",
                        Input(j));
      }
      absl::StrAppend(&sql, Documents(i));
    }
    if (!_key_above.empty()) {
      absl::StrAppend(&sql, ") AS u WHERE ", Input(0), " IS NOT NULL");
    }
    absl::StrAppend(&sql, ") AS d");
    if (const auto& level = _levels.front();
        level.agg && !level.agg->tests.empty()) {
      absl::StrAppend(&sql, " WHERE ", absl::StrJoin(KeyTests(level), " AND "));
    }
    if (_levels.size() == 1) {
      return keys.empty() ? sql : absl::StrCat(sql, " GROUP BY ", keys);
    }
    absl::StrAppend(&sql, " GROUP BY GROUPING SETS (");
    irs::containers::FlatHashSet<uint64_t> sets;
    for (const auto& level : _levels) {
      if (sets.insert(GroupingOf(level)).second) {
        absl::StrAppend(&sql, sets.size() == 1 ? "(" : ", (",
                        Inputs(level.keys), ")");
      }
    }
    return absl::StrCat(sql, ")");
  }

  // What grouping() of all the keys is for the level: a bit for each that isn't
  // one of its own, the first key's the highest.
  uint64_t GroupingOf(const Level& level) const {
    uint64_t bits = 0;
    for (const auto key : _keys) {
      bits = bits * 2 + (absl::c_linear_search(level.keys, key) ? 0 : 1);
    }
    return bits;
  }

  // The groups that are buckets of the level.
  std::string GroupsOf(const Level& level) const {
    const auto least = level.agg ? level.agg->min_count : 0;
    const auto counts =
      absl::StrCat(Aggregate(level.count), " >= ", std::max<int64_t>(least, 1));
    if (_levels.size() == 1) {
      return least > 1 ? absl::StrCat(" WHERE ", counts) : "";
    }
    auto sql = absl::StrCat(" WHERE s = ", GroupingOf(level));
    if (level.depth > 0) {
      absl::StrAppend(&sql, " AND ", Input(level.key), " IS NOT NULL AND ",
                      counts);
      for (const auto& test : KeyTests(level)) {
        absl::StrAppend(&sql, " AND ", test);
      }
    }
    return sql;
  }

  // Only the documents of each key in one index.
  bool IsPlainCount(const Level& level) const {
    return _targets.size() == 1 && _aggregates.size() == 1 &&
           _inputs.size() == 1 && level.agg->tests.empty() &&
           level.agg->min_count <= 1;
  }

  // Without subqueries, which take time to plan.
  std::string CountSql(const Level& level) const {
    auto sql =
      absl::StrCat("SELECT ", _inputs.front().front(), " AS ", Input(level.key),
                   ", count(*) AS ", Aggregate(level.count));
    if (level.HasLimit()) {
      absl::StrAppend(&sql, ", sum(count(*)) OVER () AS t");
    }
    absl::StrAppend(&sql, Documents(0), " GROUP BY 1 ORDER BY ", level.order);
    if (level.HasLimit()) {
      absl::StrAppend(&sql, " LIMIT ", Limit(level));
    }
    return sql;
  }

  static int64_t Limit(const Level& level) {
    return std::min<int64_t>(level.agg->size, kMaxBuckets + 1);
  }

  // A level inside no other buckets with a key.
  std::string OuterSql(const Level& level) const {
    if (level.depth == 0) {
      return absl::StrCat("SELECT ", Aggregates(level), " FROM g",
                          GroupsOf(level));
    }
    auto sql =
      absl::StrCat("SELECT ", Input(level.key), ", ", Aggregates(level));
    if (level.HasLimit()) {
      absl::StrAppend(&sql, ", sum(", Aggregate(level.count), ") OVER () AS t");
    }
    absl::StrAppend(&sql, " FROM g", GroupsOf(level), " ORDER BY ",
                    level.order);
    if (level.HasLimit()) {
      absl::StrAppend(&sql, " LIMIT ", Limit(level));
    }
    return _levels.size() == 1
             ? sql
             : absl::StrCat("SELECT row_number() OVER () AS ", Rank(0),
                            ", * FROM (", sql, ") AS r");
  }

  std::string InnerSql(const Level& level) const {
    const auto around = Inputs(_levels[level.parent].keys);
    const auto ranks = Ranks(level.depth - 1);
    const auto rank = Rank(level.depth - 1);
    auto sql =
      absl::StrCat("SELECT ", ranks, ", ", Inputs(level.keys), ", ",
                   Aggregates(level), ", row_number() OVER (PARTITION BY ",
                   ranks, " ORDER BY ", level.order, ") AS ", rank);
    if (level.HasLimit()) {
      absl::StrAppend(&sql, ", sum(", Aggregate(level.count),
                      ") OVER (PARTITION BY ", ranks, ") AS t");
    }
    absl::StrAppend(&sql, " FROM g JOIN (SELECT ", ranks, ", ", around,
                    " FROM l", level.parent, ") AS p USING (", around, ")",
                    GroupsOf(level));
    if (level.HasLimit()) {
      absl::StrAppend(&sql, " QUALIFY ", rank, " <= ", level.agg->size);
    }
    return sql;
  }

  const std::vector<SearchTarget>& _all;
  // Those with documents for the answer.
  std::vector<const SearchTarget*> _targets;
  Nodes _roots;
  // The root is a condition on the documents instead of on the aggregates.
  bool _narrows = false;
  // What the documents of each target are read as.
  std::vector<std::vector<std::string>> _inputs;
  // No index has the field of the root.
  bool _is_empty = false;
  // Of each target, whether a document has a value for an outermost key.
  std::vector<std::string> _present;
  // The outermost key of a histogram over several targets: the optimizer knows
  // its range only above the union, next to the test for null.
  std::string _key_above;
  std::vector<size_t> _keys;
  irs::containers::FlatHashMap<std::string, size_t> _aggregates;
  size_t _asked = 0;
  std::vector<Level> _levels;
  Slot _root;
};

// Writes the answer from the rows of a statement.
class AnswerWriter {
 public:
  AnswerWriter(const Statement& statement, duckdb::QueryResult& result,
               sdb::utils::JsonBuilder& sb)
    : _levels{statement.Levels()}, _result{result}, _sb{sb} {
    for (size_t i = 0; i < result.ColumnCount(); ++i) {
      _names.emplace(result.ColumnName(i), i);
    }
    _texts.resize(result.ColumnCount());
    const auto rows = static_cast<size_t>(result.RowCount());
    AddBuckets(rows);
    if (const auto total = _names.find("t"); total != _names.end()) {
      _totals = ColumnValues<int64_t>(result, total->second);
    }
    if (_levels.size() == 1) {
      _next.push_back(0);
      _ends.push_back(rows);
      return;
    }
    const auto level_of = ColumnValues<int64_t>(result, _names.at("l"));
    for (size_t i = 0; i < _levels.size(); ++i) {
      const auto found = absl::c_equal_range(level_of, static_cast<int64_t>(i));
      _next.push_back(found.first - level_of.begin());
      _ends.push_back(found.second - level_of.begin());
    }
    for (size_t i = 0; _names.contains(Rank(i)); ++i) {
      _ranks.push_back(ColumnValues<int64_t>(result, _names.at(Rank(i))));
    }
  }

  // For the bucket in the row.
  void Append(const Slot& slot, size_t row) {
    _sb.AppendQuoted(std::string_view{slot.agg->name});
    _sb.Colon();
    switch (slot.agg->kind) {
      case Aggregation::Kind::kTerms:
        AppendTerms(slot, row);
        break;
      case Aggregation::Kind::kDateHistogram:
      case Aggregation::Kind::kHistogram:
        AppendHistogram(slot, row);
        break;
      case Aggregation::Kind::kMissing:
      case Aggregation::Kind::kFilter:
        _sb.AppendRaw("{");
        AppendBucket(slot.buckets.front(), row);
        break;
      case Aggregation::Kind::kFilters:
        AppendFilters(slot, row);
        break;
      case Aggregation::Kind::kStats:
      case Aggregation::Kind::kExtendedStats:
        AppendStats(slot, row);
        break;
      case Aggregation::Kind::kRange:
        AppendRanges(slot, row);
        break;
      case Aggregation::Kind::kPercentiles:
        AppendPercentiles(slot, row);
        break;
      default:
        AppendMetric(slot, row);
    }
  }

 private:
  struct Rows {
    size_t begin;
    size_t end;
  };
  struct Place {
    double key;
    size_t row;  // kNone = no document is in the bucket
  };

  void AddBuckets(size_t count) {
    _count += count;
    if (_count > kMaxBuckets) {
      Fail(absl::StrCat("Trying to create too many buckets. Must be less than ",
                        "or equal to: [", kMaxBuckets,
                        "] but this number of buckets was exceeded."),
           "too_many_buckets_exception");
    }
  }

  static double AsNumber(std::string_view text) {
    double value = 0;
    SDB_ENSURE(absl::SimpleAtod(text, &value), "a number");
    return value;
  }

  const ColumnTexts& Texts(std::string_view name) {
    const auto column = _names.at(name);
    auto& texts = _texts[column];
    if (!texts) {
      texts.emplace(_result, column, CellText::kEsJson);
    }
    return *texts;
  }

  bool IsNull(std::string_view name, size_t row) {
    return Texts(name).IsNull(row);
  }

  std::string_view Text(std::string_view name, size_t row) {
    return IsNull(name, row) ? "null" : Texts(name)[row];
  }

  int64_t Whole(std::string_view name, size_t row) {
    int64_t value = 0;
    SDB_ENSURE(absl::SimpleAtoi(Text(name, row), &value), "a whole number");
    return value;
  }

  std::string_view KeyOf(const Slot& slot, size_t row) {
    return Text(Input(_levels[slot.level].key), row);
  }

  // The buckets inside the one in the row. Those around them are written in the
  // order of the rows.
  Rows Take(const Slot& slot, size_t row) {
    auto& next = _next[slot.level];
    const auto begin = next;
    const auto end = _ends[slot.level];
    const auto around = std::span{_ranks}.first(_levels[slot.level].depth - 1);
    while (
      next < end && (row != kNone || around.empty()) &&
      absl::c_all_of(
        around, [&](const auto& ranks) { return ranks[next] == ranks[row]; })) {
      ++next;
    }
    return {begin, next};
  }

  // What follows the key, and the end of the object.
  void AppendBucket(const Slot::Bucket& bucket, size_t row) {
    _sb.AppendRaw(R"("doc_count":)");
    _sb.AppendRaw(row == kNone ? "0" : Text(Aggregate(bucket.count), row));
    for (const auto& agg : bucket.aggs) {
      _sb.Comma();
      Append(agg, row);
    }
    _sb.EndObject();
  }

  void AppendTerms(const Slot& slot, size_t row) {
    const auto& bucket = slot.buckets.front();
    const auto [begin, end] = Take(slot, row);
    int64_t other = begin == end ? 0 : _totals[begin];
    for (auto i = begin; i < end; ++i) {
      other -= Whole(Aggregate(bucket.count), i);
    }
    _sb.AppendRaw(R"({"doc_count_error_upper_bound":0,)"
                  R"("sum_other_doc_count":)");
    _sb.Append(other);
    _sb.AppendRaw(R"(,"buckets":[)");
    for (auto i = begin; i < end; ++i) {
      _sb.AppendRaw(i == begin ? R"({"key":)" : R"(,{"key":)");
      const auto key = KeyOf(slot, i);
      if (slot.type == "boolean") {
        _sb.AppendRaw(key == "true" ? R"(1,"key_as_string":"true")"
                                    : R"(0,"key_as_string":"false")");
      } else {
        _sb.AppendRaw(key);
      }
      if (int64_t ms = 0; slot.format && absl::SimpleAtoi(key, &ms)) {
        _sb.AppendRaw(R"(,"key_as_string":)");
        AppendDate(_sb, *slot.format, ms);
      }
      _sb.Comma();
      AppendBucket(bucket, i);
    }
    _sb.AppendRaw("]}");
  }

  // With the gaps between the rows, if they are buckets.
  std::vector<Place> Places(const Slot& slot, Rows rows) {
    const auto& agg = *slot.agg;
    const auto& histogram = agg.histogram;
    std::vector<Place> places;
    places.reserve(rows.end - rows.begin);
    for (auto i = rows.begin; i < rows.end; ++i) {
      places.emplace_back(AsNumber(KeyOf(slot, i)), i);
    }
    if (agg.min_count > 0) {
      return places;
    }
    const bool descending = !agg.order.empty() && agg.order.front().descending;
    if (descending) {
      absl::c_reverse(places);
    }
    std::vector<Place> filled;
    const auto extend = [&](double key, size_t row) {
      while (!filled.empty() && filled.back().key < key) {
        const auto next = histogram.Next(filled.back().key);
        if (next >= key) {
          break;
        }
        AddBuckets(1);
        filled.emplace_back(next, kNone);
      }
      if (filled.empty() || filled.back().key < key) {
        AddBuckets(row == kNone ? 1 : 0);
        filled.emplace_back(key, row);
      }
    };
    if (histogram.least && (!places.empty() || histogram.most)) {
      const auto least = histogram.KeyOf(*histogram.least);
      if (places.empty() || least < places.front().key) {
        extend(least, kNone);
      }
    }
    for (const auto& place : places) {
      extend(place.key, place.row);
    }
    if (histogram.most && !filled.empty()) {
      extend(histogram.KeyOf(*histogram.most), kNone);
    }
    if (descending) {
      absl::c_reverse(filled);
    }
    return filled;
  }

  void AppendHistogram(const Slot& slot, size_t row) {
    const auto& histogram = slot.agg->histogram;
    const bool keyed = slot.agg->buckets == Aggregation::Buckets::kKeyed;
    const auto places = Places(slot, Take(slot, row));
    _sb.AppendRaw(keyed ? R"({"buckets":{)" : R"({"buckets":[)");
    for (bool first = true; const auto& place : places) {
      if (!std::exchange(first, false)) {
        _sb.Comma();
      }
      const auto start = histogram.Start(place.key);
      const auto append_name = [&] {
        if (slot.format) {
          const auto ms = static_cast<int64_t>(start);
          AppendDate(_sb, *slot.format, ms, /*nanos=*/false,
                     histogram.OffsetAt(ms));
        } else {
          _sb.AppendQuoted(connector::EsDoubleText(start));
        }
      };
      if (keyed) {
        append_name();
        _sb.Colon();
      }
      _sb.StartObject();
      if (IsLabeled(slot)) {
        _sb.AppendRaw(R"("key_as_string":)");
        append_name();
        _sb.Comma();
      }
      _sb.AppendRaw(R"("key":)");
      if (slot.format) {
        _sb.Append(static_cast<int64_t>(start));
      } else {
        AppendNumber(start);
      }
      _sb.Comma();
      AppendBucket(slot.buckets.front(), place.row);
    }
    _sb.AppendRaw(keyed ? "}}" : "]}");
  }

  void AppendFilters(const Slot& slot, size_t row) {
    using enum Aggregation::Buckets;
    const auto& agg = *slot.agg;
    const bool keyed = agg.buckets == kKeyed;
    _sb.AppendRaw(keyed ? R"({"buckets":{)" : R"({"buckets":[)");
    for (size_t i = 0; i < slot.buckets.size(); ++i) {
      if (i > 0) {
        _sb.Comma();
      }
      const auto& key =
        i < agg.filters.size() ? agg.filters[i].key : *agg.other;
      if (keyed) {
        _sb.AppendQuoted(key);
        _sb.AppendRaw(":{");
      } else if (agg.buckets == kListed) {
        _sb.AppendRaw(R"({"key":)");
        _sb.AppendQuoted(key);
        _sb.Comma();
      } else {
        _sb.AppendRaw("{");
      }
      AppendBucket(slot.buckets[i], row);
    }
    _sb.AppendRaw(keyed ? "}}" : "]}");
  }

  static bool IsLabeled(const Slot& slot) {
    return slot.format || slot.type == "boolean" ||
           slot.type == "unsigned_long";
  }

  // The number as its field shows it; stats shows booleans and numbers without
  // quotes.
  void AppendLabel(const Slot& slot, std::string_view text, bool quoted) {
    const auto value = AsNumber(text);
    if (slot.format) {
      AppendMetricDate(_sb, *slot.format, value);
      return;
    }
    const auto label = slot.type == "boolean"
                         ? std::string{value == 0 ? "false" : "true"}
                         : connector::EsDoubleText(value);
    quoted ? _sb.AppendQuoted(label) : _sb.AppendRaw(label);
  }

  // A sum of dates can be later than any date that is stored.
  static void CheckSum(const Slot& slot, std::string_view text) {
    double sum = 0;
    if (slot.format && !slot.agg->format.empty() &&
        absl::SimpleAtod(text, &sum) &&
        !connector::EsDateFromEpochMs(ToMillis(sum))) {
      Fail(absl::StrCat("the aggregation [", slot.agg->name,
                        "] sums dates to one that the format [",
                        slot.agg->format, "] is not supported for"));
    }
  }

  void AppendStats(const Slot& slot, size_t row) {
    const auto text = [&](size_t i) {
      static constexpr std::string_view kEmpty[] = {"0",    "null", "null",
                                                    "null", "0.0",  "0.0"};
      return row == kNone ? kEmpty[i] : Text(Aggregate(slot.values[i]), row);
    };
    CheckSum(slot, text(4));
    _sb.StartObject();
    for (size_t i = 0; i < slot.values.size(); ++i) {
      if (i > 0) {
        _sb.Comma();
      }
      _sb.AppendQuoted(kStatsNames[i]);
      _sb.Colon();
      const bool empty = i > 4 && text(0) == "0";
      _sb.AppendRaw(empty ? "null" : text(i));
    }
    if (slot.agg->kind == Aggregation::Kind::kExtendedStats) {
      AppendDeviation(*slot.agg, AsNumber(text(0)), AsNumber(text(4)),
                      AsNumber(text(5)));
      _sb.EndObject();
      return;
    }
    const bool labeled = IsLabeled(slot) && text(0) != "0";
    for (size_t i = 1; labeled && i < slot.values.size(); ++i) {
      _sb.Comma();
      _sb.AppendQuoted(absl::StrCat(kStatsNames[i], "_as_string"));
      _sb.Colon();
      AppendLabel(slot, text(i), false);
    }
    _sb.EndObject();
  }

  void AppendNumber(double value) {
    if (std::isfinite(value)) {
      _sb.AppendRaw(connector::EsDoubleText(value));
    } else {
      _sb.AppendQuoted(connector::EsDoubleText(value));
    }
  }

  // What extended_stats has after the sums.
  void AppendDeviation(const Aggregation& agg, double count, double sum,
                       double squares) {
    const auto append = [&](std::string_view name, double value) {
      _sb.AppendQuoted(name);
      _sb.Colon();
      count == 0 ? _sb.AppendRaw("null") : AppendNumber(value);
    };
    const auto spread = std::max(squares - sum * sum / count, 0.0);
    const auto population = spread / count;
    const auto sampling = count == 1 ? std::nan("") : spread / (count - 1);
    for (const auto& [name, of] :
         {std::pair{"variance", +[](double value) { return value; }},
          std::pair{"std_deviation",
                    +[](double value) { return std::sqrt(value); }}}) {
      _sb.Comma();
      append(name, of(population));
      _sb.Comma();
      append(absl::StrCat(name, "_population"), of(population));
      _sb.Comma();
      append(absl::StrCat(name, "_sampling"), of(sampling));
    }
    const auto average = sum / count;
    _sb.AppendRaw(R"(,"std_deviation_bounds":{)");
    for (const auto& [suffix, variance] :
         {std::pair{"", population}, std::pair{"_population", population},
          std::pair{"_sampling", sampling}}) {
      const auto width = agg.sigma * std::sqrt(variance);
      if (*suffix != '\0') {
        _sb.Comma();
      }
      append(absl::StrCat("upper", suffix), average + width);
      _sb.Comma();
      append(absl::StrCat("lower", suffix), average - width);
    }
    _sb.EndObject();
  }

  void AppendRanges(const Slot& slot, size_t row) {
    const auto& agg = *slot.agg;
    const bool keyed = agg.buckets == Aggregation::Buckets::kKeyed;
    const auto text = [&](double end) {
      if (!slot.format) {
        return connector::EsDoubleText(end);
      }
      const auto ms = static_cast<int64_t>(end);
      return slot.format->Write(duckdb::Timestamp::FromEpochMs(ms),
                                agg.histogram.OffsetAt(ms));
    };
    const auto append_end = [&](std::string_view name,
                                const std::optional<double>& end) {
      if (!end) {
        return;
      }
      _sb.AppendQuoted(name);
      _sb.Colon();
      AppendNumber(*end);
      _sb.Comma();
      if (IsLabeled(slot)) {
        _sb.AppendQuoted(absl::StrCat(name, "_as_string"));
        _sb.Colon();
        slot.format ? _sb.AppendQuoted(text(*end)) : AppendNumber(*end);
        _sb.Comma();
      }
    };
    _sb.AppendRaw(keyed ? R"({"buckets":{)" : R"({"buckets":[)");
    for (size_t i = 0; i < agg.ranges.size(); ++i) {
      const auto& [name, from, to] = agg.ranges[i];
      const auto key = !name.empty() ? name
                                     : absl::StrCat(from ? text(*from) : "*",
                                                    "-", to ? text(*to) : "*");
      if (i > 0) {
        _sb.Comma();
      }
      if (keyed) {
        _sb.AppendQuoted(key);
        _sb.AppendRaw(":{");
      } else {
        _sb.AppendRaw(R"({"key":)");
        _sb.AppendQuoted(key);
        _sb.Comma();
      }
      append_end("from", from);
      append_end("to", to);
      AppendBucket(slot.buckets[i], row);
    }
    _sb.AppendRaw(keyed ? "}}" : "]}");
  }

  // A text is quoted like in JSON.
  static std::vector<std::string_view> SplitText(std::string_view quoted) {
    return absl::StrSplit(quoted.substr(1, quoted.size() - 2), ',');
  }

  void AppendPercentiles(const Slot& slot, size_t row) {
    const auto& agg = *slot.agg;
    const bool keyed = agg.buckets == Aggregation::Buckets::kKeyed;
    const std::vector<std::string_view> values =
      row == kNone || IsNull(Aggregate(slot.values.front()), row)
        ? std::vector<std::string_view>{}
        : SplitText(Text(Aggregate(slot.values.front()), row));
    _sb.AppendRaw(keyed ? R"({"values":{)" : R"({"values":[)");
    for (size_t i = 0; i < agg.percents.size(); ++i) {
      if (i > 0) {
        _sb.Comma();
      }
      const auto name = connector::EsDoubleText(agg.percents[i]);
      if (keyed) {
        _sb.AppendQuoted(name);
        _sb.Colon();
      } else {
        _sb.AppendRaw(R"({"key":)");
        _sb.AppendRaw(name);
        _sb.AppendRaw(R"(,"value":)");
      }
      if (values.empty()) {
        _sb.AppendRaw("null");
      } else {
        AppendNumber(AsNumber(values[i]));
        if (IsLabeled(slot)) {
          _sb.Comma();
          _sb.AppendQuoted(keyed ? absl::StrCat(name, "_as_string")
                                 : "value_as_string");
          _sb.Colon();
          AppendLabel(slot, values[i], true);
        }
      }
      if (!keyed) {
        _sb.EndObject();
      }
    }
    _sb.AppendRaw(keyed ? "}}" : "]}");
  }

  void AppendMetric(const Slot& slot, size_t row) {
    const auto kind = slot.agg->kind;
    const bool counts = kind == Aggregation::Kind::kValueCount ||
                        kind == Aggregation::Kind::kCardinality;
    const auto text = [&] -> std::string_view {
      if (row != kNone) {
        return Text(Aggregate(slot.values.front()), row);
      }
      return counts ? "0" : kind == Aggregation::Kind::kSum ? "0.0" : "null";
    }();
    _sb.AppendRaw(R"({"value":)");
    _sb.AppendRaw(text);
    if (!counts && text != "null" && IsLabeled(slot)) {
      CheckSum(slot, text);
      _sb.AppendRaw(R"(,"value_as_string":)");
      AppendLabel(slot, text, true);
    }
    _sb.EndObject();
  }

  const std::vector<Level>& _levels;
  duckdb::QueryResult& _result;
  sdb::utils::JsonBuilder& _sb;
  irs::containers::FlatHashMap<std::string, size_t> _names;
  std::vector<std::optional<ColumnTexts>> _texts;
  std::vector<int64_t> _totals;  // of the documents in all buckets of a terms
  // Of each level, the first row that isn't written yet and the end.
  std::vector<size_t> _next;
  std::vector<size_t> _ends;
  // Of each depth, the place of the bucket among those beside it.
  std::vector<std::vector<int64_t>> _ranks;
  size_t _count = 0;  // of the buckets
};

}  // namespace

Aggregation TranslateAggregation(std::string_view name, JsonValue value,
                                 const Scope& scope) {
  if (name.empty() || name.find_first_of("[]>") != std::string_view::npos) {
    Fail(absl::StrCat("Invalid aggregation name [", name,
                      "]. Aggregation names can contain any character except ",
                      "'[', ']', and '>'"),
         "parsing_exception");
  }
  Aggregation agg;
  agg.name = name;
  bool has_kind = false;
  bool has_aggs = false;
  for (auto entry : Object(value, "aggs")) {
    const auto key = Key(entry);
    if (key == "aggs" || key == "aggregations") {
      if (std::exchange(has_aggs, true)) {
        Fail(absl::StrCat("Found two sub aggregation definitions under [", name,
                          "]"),
             "parsing_exception");
      }
      for (auto inner : Object(Value(entry), key)) {
        agg.aggs.push_back(
          TranslateAggregation(Key(inner), Value(inner), scope));
      }
      continue;
    }
    if (key == "meta") {
      Fail("[meta] of an aggregation is not supported yet");
    }
    if (has_kind) {
      Fail(absl::StrCat("aggregation [", name, "] must have exactly one type"));
    }
    has_kind = true;
    agg.type = key;
    agg.kind = ReadAggregationKind(key);
    if (agg.kind == Aggregation::Kind::kFilter) {
      auto filter = Value(entry);
      if (Type(filter, key) != simdjson::ondemand::json_type::object) {
        Fail(absl::StrCat("Expected [START_OBJECT] under [filter] in [", name,
                          "]"),
             "parsing_exception");
      }
      agg.filters.emplace_back(std::string{}, ReadFilter(filter, scope));
      continue;
    }
    if (agg.kind == Aggregation::Kind::kFilters) {
      ReadAggregationFilters(Value(entry), scope, agg);
      continue;
    }
    ReadFieldAggregation(Value(entry), scope, agg);
  }
  if (!has_kind) {
    Fail(absl::StrCat("Missing definition for aggregation [", name, "]"),
         "parsing_exception");
  }
  if (!agg.aggs.empty() && agg.filters.empty() && !HasKeys(agg) &&
      agg.kind != Aggregation::Kind::kMissing &&
      agg.kind != Aggregation::Kind::kRange) {
    Fail(absl::StrCat("Aggregator [", name, "] of type [", agg.type,
                      "] cannot accept sub-aggregations"));
  }
  if (!agg.filters.empty()) {
    return agg;
  }
  const auto field = FindField(scope.fields, agg.field);
  if (field.kind == FieldKind::Vector ||
      (field.kind == FieldKind::Boolean &&
       agg.kind == Aggregation::Kind::kDateHistogram) ||
      ((field.kind == FieldKind::Keyword || field.kind == FieldKind::Ip ||
        field.kind == FieldKind::Geo) &&
       (agg.kind != Aggregation::Kind::kTerms ||
        field.kind == FieldKind::Geo) &&
       agg.kind != Aggregation::Kind::kValueCount &&
       agg.kind != Aggregation::Kind::kMissing &&
       agg.kind != Aggregation::Kind::kCardinality)) {
    Fail(absl::StrCat("Field [", agg.field, "] of type [", field.type,
                      "] is not supported for aggregation [", agg.type, "]"));
  }
  const auto needed = agg.type == "date_range" ? FieldKind::Date
                      : agg.kind == Aggregation::Kind::kRange ||
                          agg.kind == Aggregation::Kind::kExtendedStats
                        ? FieldKind::Number
                        : field.kind;
  if ((field.kind != needed && field.kind != FieldKind::Unmapped) ||
      (field.type == "unsigned_long" &&
       agg.kind == Aggregation::Kind::kExtendedStats)) {
    Fail(absl::StrCat("[", agg.type, "] on the field [", agg.field,
                      "] of type [", field.type, "] is not supported yet"));
  }
  if (agg.kind == Aggregation::Kind::kDateHistogram) {
    if (field.kind == FieldKind::Number) {
      Fail(absl::StrCat("[date_histogram] on field [", agg.field, "] of type [",
                        field.type, "] is not supported yet"));
    }
  }
  return agg;
}

bool RefusesAggregation(const std::vector<SearchTarget>& targets,
                        const Aggregation& agg, HttpResponseWriter& writer) {
  const auto column = FindColumn(targets, agg.field);
  const bool agrees = [&] {
    switch (agg.kind) {
      case Aggregation::Kind::kValueCount:
      case Aggregation::Kind::kMissing:
        return true;
      case Aggregation::Kind::kCardinality:
        return column.compatible &&
               absl::c_none_of(targets, [&](const SearchTarget& target) {
                 const auto type = TypeIn(target, agg.field);
                 return !type.empty() && IsWhole(type) != IsWhole(column.type);
               });
      default:
        return column.compatible;
    }
  }();
  if (!agrees) {
    WriteError(
      writer, HttpStatus::BadRequest, "illegal_argument_exception",
      absl::StrCat("Merging/Reducing the aggregations failed when computing ",
                   "the aggregation [", agg.name, "] because the field you ",
                   "gave in the aggregation query existed as two different ",
                   "types in two different indices"));
  }
  return !agrees || absl::c_any_of(agg.aggs, [&](const Aggregation& inner) {
    return RefusesAggregation(targets, inner, writer);
  });
}

yaclib::Task<bool> RunAggregation(IndexReader& reader,
                                  const std::vector<SearchTarget>& targets,
                                  size_t position, std::string_view index,
                                  sdb::utils::JsonBuilder& sb,
                                  HttpResponseWriter& writer) {
  const auto refuses = [&](auto act) {
    try {
      act();
      return false;
    } catch (const DslError& error) {
      WriteError(writer, HttpStatus::BadRequest, error.type, error.reason);
      return true;
    }
  };
  std::optional<Statement> statement;
  if (refuses([&] { statement.emplace(targets, position); })) {
    co_return false;
  }
  const auto result = co_await reader.Run(statement->Sql(), index);
  co_return result && !refuses([&] {
    AnswerWriter{*statement, *result, sb}.Append(statement->Root(), 0);
  });
}

}  // namespace sdb::network::http::es
