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
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/time/time.h>

#include <algorithm>
#include <cmath>
#include <iresearch/main/query_result.hpp>
#include <optional>
#include <string>

#include "connector/functions/es_common.hpp"
#include "connector/functions/es_date.hpp"
#include "connector/functions/es_number.hpp"
#include "network/http/common.hpp"
#include "network/http/es/common.hpp"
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
  "date_range",
  "derivative",
  "diversified_sampler",
  "extended_stats",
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
  "histogram",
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
  "percentiles",
  "percentiles_bucket",
  "random_sampler",
  "range",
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

// The date_trunc unit of a calendar_interval.
std::string_view TruncUnit(std::string_view interval) {
  struct Unit {
    std::string_view name;
    std::string_view symbol;
  };
  static constexpr Unit kUnits[] = {
    {"minute", "1m"}, {"hour", "1h"},    {"day", "1d"},  {"week", "1w"},
    {"month", "1M"},  {"quarter", "1q"}, {"year", "1y"},
  };
  const auto unit = absl::c_find_if(kUnits, [&](const Unit& each) {
    return interval == each.name || interval == each.symbol;
  });
  if (unit == std::end(kUnits)) {
    Fail(
      absl::StrCat("calendar_interval [", interval, "] is not supported yet"));
  }
  return unit->name;
}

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

Aggregation::Kind ReadAggregationKind(std::string_view type) {
  using enum Aggregation::Kind;
  struct Named {
    std::string_view name;
    Aggregation::Kind kind;
  };
  static constexpr Named kKinds[] = {
    {"terms", kTerms},
    {"date_histogram", kDateHistogram},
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

struct AggregationSource {
  std::string relation;
  std::string where = "TRUE";
  std::string column;
  std::string_view type;  // of the field in the mapping
};

// A date_nanos is cut to milliseconds by its column.
std::string_view AggregatedType(std::string_view type) {
  return type == "date_nanos" ? "date" : type;
}

// The documents of a missing or filter aggregation.
Condition CountedBy(const SearchTarget& target, const Aggregation& agg) {
  return Condition::All(
    {target.spec.where,
     agg.kind == Aggregation::Kind::kMissing
       ? Condition{absl::StrCat(agg.column, " IS NULL")}
       : FilterCondition(target, agg.filters.front().filter)});
}

// Which of the filters each document matches.
std::string FilterFlags(const SearchTarget& target, const Aggregation& agg) {
  std::string sql;
  for (size_t i = 0; i < agg.filters.size(); ++i) {
    absl::StrAppend(&sql, i == 0 ? "" : ", ", "coalesce(",
                    FilterCondition(target, agg.filters[i].filter)
                      .Sql(Condition::Use::Filter),
                    ", FALSE) AS \"_f", i, "\"");
  }
  return sql;
}

AggregationSource AggregationInput(const std::vector<SearchTarget>& targets,
                                   size_t agg) {
  const auto& request = targets.front().spec.aggs[agg];
  const auto kind = request.kind;
  const auto& field = request.field;
  const auto& column = request.column;
  const auto rows = [&](auto select) {
    std::string sql;
    for (const auto* target : Matching(targets)) {
      absl::StrAppend(&sql, sql.empty() ? "(" : " UNION ALL ",
                      select(*target, target->spec.aggs[agg]));
    }
    return absl::StrCat(sql, ") AS t");
  };
  if (kind == Aggregation::Kind::kFilters) {
    return {rows([](const SearchTarget& target, const Aggregation& each) {
      return absl::StrCat("SELECT ", FilterFlags(target, each), From(target));
    })};
  }
  if (kind == Aggregation::Kind::kMissing ||
      kind == Aggregation::Kind::kFilter) {
    if (targets.size() == 1) {
      return {
        absl::StrCat(SearchRelation(targets.front()), " AS t"),
        CountedBy(targets.front(), request).Sql(UseOf(targets.front().spec))};
    }
    return {rows([](const SearchTarget& target, const Aggregation& each) {
      const auto counted = CountedBy(target, each);
      return absl::StrCat("SELECT 1",
                          From(target, UseOf(target.spec), {&counted}));
    })};
  }
  if (targets.size() == 1) {
    return {absl::StrCat(SearchRelation(targets.front()), " AS t"),
            targets.front().spec.where.Sql(UseOf(targets.front().spec)), column,
            AggregatedType(TypeIn(targets.front(), field))};
  }
  const auto common = FindColumn(targets, field);
  const auto cast = kind == Aggregation::Kind::kValueCount
                      ? std::string_view{"VARCHAR"}
                      : common.cast;
  std::string sql;
  for (const auto* target : Matching(targets)) {
    if (!TypeIn(*target, field).empty()) {
      absl::StrAppend(&sql, sql.empty() ? "(" : " UNION ALL ", "SELECT ",
                      Cast(target->spec.aggs[agg].column, cast),
                      " AS \"_value\"", From(*target));
    }
  }
  if (sql.empty()) {
    absl::StrAppend(
      &sql, "(SELECT NULL::",
      kind == Aggregation::Kind::kDateHistogram ? "TIMESTAMP" : "DOUBLE",
      " AS \"_value\" WHERE FALSE");
  }
  return {absl::StrCat(sql, ") AS t"), "TRUE", "\"_value\"",
          AggregatedType(common.type)};
}

int64_t ToMillis(double value) {
  constexpr double kMost = 9.2e18;
  return static_cast<int64_t>(std::clamp(value, -kMost, kMost));
}

// A sum of dates can be later than any date that is stored.
bool RefusesSum(const Aggregation& agg, double sum,
                HttpResponseWriter& writer) {
  if (agg.format.empty() || connector::EsDateFromEpochMs(ToMillis(sum))) {
    return false;
  }
  WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
             absl::StrCat("the aggregation [", agg.name,
                          "] sums dates to one that the format [", agg.format,
                          "] is not supported for"));
  return true;
}

void AppendMetricDate(sdb::utils::JsonBuilder& sb, const Aggregation& agg,
                      double value) {
  const auto ms = ToMillis(value);
  if (connector::EsDateFromEpochMs(ms)) {
    AppendDate(sb, connector::EsDateFormat{agg.format}, ms);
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

// min and max find the value first, which the statistics may answer.
std::string MetricSql(Aggregation::Kind kind, const AggregationSource& source) {
  switch (kind) {
    case Aggregation::Kind::kMin:
    case Aggregation::Kind::kMax:
      return absl::StrCat(
        NumberOf(absl::StrCat(kind == Aggregation::Kind::kMin ? "min(" : "max(",
                              source.column, ")"),
                 source.type),
        "::DOUBLE");
    case Aggregation::Kind::kAvg:
      return absl::StrCat("avg(", NumberOf(source.column, source.type),
                          ")::DOUBLE");
    case Aggregation::Kind::kSum:
      return absl::StrCat("coalesce(sum(", NumberOf(source.column, source.type),
                          ")::DOUBLE, 0)");
    case Aggregation::Kind::kValueCount:
      return absl::StrCat("count(", source.column, ")");
    default:
      return absl::StrCat("approx_count_distinct(", source.column, ")");
  }
}

}  // namespace

Aggregation TranslateAggregation(std::string_view name, JsonValue value,
                                 const Scope& scope) {
  const auto& fields = scope.fields;
  Aggregation agg;
  agg.name = name;
  bool has_kind = false;
  for (auto entry : Object(value, "aggs")) {
    const auto key = Key(entry);
    if (key == "aggs" || key == "aggregations") {
      Fail("sub-aggregations are not supported yet");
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
    for (auto param : Object(Value(entry), key)) {
      const auto param_key = Key(param);
      if (param_key == "field") {
        agg.field = String(Value(param), "field");
        agg.column = [&] -> std::string {
          const bool counts_missing = agg.kind == Aggregation::Kind::kMissing;
          if (counts_missing && agg.field.starts_with('_')) {
            Fail(absl::StrCat("[missing] on the field [", agg.field,
                              "] is not supported yet"));
          }
          auto field = SortableField(fields, agg.field);
          agg.format = field.format;
          const bool takes_unmapped =
            counts_missing || agg.kind == Aggregation::Kind::kStats;
          return takes_unmapped && field.kind == FieldKind::Unmapped
                   ? "NULL::DOUBLE"
                 // Elasticsearch aggregates them by the millisecond.
                 : IsNanos(field) ? absl::StrCat("make_timestamp_ms(epoch_ns(",
                                                 field.sql, ") // 1000000)")
                                  : ValueSql(field);
        }();
      } else if (param_key == "calendar_interval" &&
                 agg.kind == Aggregation::Kind::kDateHistogram) {
        agg.interval = TruncUnit(String(Value(param), "calendar_interval"));
      } else if (param_key == "size" && agg.kind == Aggregation::Kind::kTerms) {
        agg.size = Int(Value(param), "size");
        if (agg.size <= 0) {
          Fail(absl::StrCat("[size] must be greater than 0. Found [", agg.size,
                            "] in [", name, "]"));
        }
        if (agg.size > 10000) {
          Fail("[terms] with a [size] above 10000 is not supported yet");
        }
      } else {
        Fail(absl::StrCat("[", key, "] parameter [", param_key,
                          "] is not supported yet"));
      }
    }
  }
  if (!has_kind) {
    Fail(absl::StrCat("Missing definition for aggregation [", name, "]"),
         "parsing_exception");
  }
  if (!agg.filters.empty()) {
    return agg;
  }
  if (agg.field.empty()) {
    Fail(absl::StrCat("aggregation [", name, "] requires a field"));
  }
  const auto field = FindField(fields, agg.field);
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
  if (agg.kind == Aggregation::Kind::kDateHistogram) {
    if (field.kind == FieldKind::Number) {
      Fail(absl::StrCat("[date_histogram] on field [", agg.field, "] of type [",
                        field.type, "] is not supported yet"));
    }
    if (agg.interval.empty()) {
      Fail(absl::StrCat("aggregation [", name, "] requires calendar_interval"));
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
  return !agrees;
}

yaclib::Task<bool> RunAggregation(IndexReader& reader,
                                  const std::vector<SearchTarget>& targets,
                                  size_t position, std::string_view index,
                                  sdb::utils::JsonBuilder& sb,
                                  HttpResponseWriter& writer) {
  const auto& agg = targets.front().spec.aggs[position];
  const auto source = AggregationInput(targets, position);
  const auto& [relation, filter, field, type] = source;
  const bool labeled =
    type == "date" || type == "boolean" || type == "unsigned_long";
  std::string sql;
  switch (agg.kind) {
    case Aggregation::Kind::kTerms:
      sql = absl::StrCat("SELECT ", field,
                         " AS k, count(*) AS c, sum(count(*)) OVER () AS t "
                         "FROM ",
                         relation, " WHERE (", filter, ") AND ", field,
                         " IS NOT NULL GROUP BY 1 ORDER BY c DESC, k ASC "
                         "LIMIT ",
                         agg.size);
      break;
    case Aggregation::Kind::kDateHistogram:
      // agg.interval comes from the calendar_interval whitelist.
      sql = absl::StrCat(
        "SELECT epoch_ms(b) AS k, c FROM (SELECT date_trunc('", agg.interval,
        "', ", field, ") AS b, count(*) AS c FROM ", relation, " WHERE (",
        filter, ") AND ", field, " IS NOT NULL GROUP BY 1) ORDER BY 1");
      break;
    case Aggregation::Kind::kStats:
      sql = absl::StrCat("SELECT ",
                         MetricSql(Aggregation::Kind::kValueCount, source),
                         ", ", MetricSql(Aggregation::Kind::kMin, source), ", ",
                         MetricSql(Aggregation::Kind::kMax, source), ", ",
                         MetricSql(Aggregation::Kind::kAvg, source), ", ",
                         MetricSql(Aggregation::Kind::kSum, source), " FROM ",
                         relation, " WHERE ", filter);
      break;
    case Aggregation::Kind::kMissing:
    case Aggregation::Kind::kFilter:
      sql = absl::StrCat("SELECT count(*) FROM ", relation, " WHERE ", filter);
      break;
    case Aggregation::Kind::kFilters: {
      std::string counts;
      std::string any;
      for (size_t i = 0; i < agg.filters.size(); ++i) {
        const auto* const separator = i == 0 ? "" : ", ";
        absl::StrAppend(&counts, separator, "count(*) FILTER (\"_f", i, "\")");
        absl::StrAppend(&any, i == 0 ? "" : " OR ", "\"_f", i, "\"");
      }
      if (agg.other) {
        absl::StrAppend(&counts, ", count(*) FILTER (NOT (", any, "))");
      }
      sql = absl::StrCat("SELECT ", counts, " FROM ", relation);
      break;
    }
    default:
      sql = absl::StrCat("SELECT ", MetricSql(agg.kind, source), " FROM ",
                         relation, " WHERE ", filter);
      break;
  }

  auto result = co_await reader.Run(sql, index);
  if (!result) {
    co_return false;
  }
  sb.AppendQuoted(std::string_view{agg.name});
  sb.AppendRaw(":");
  switch (agg.kind) {
    case Aggregation::Kind::kTerms: {
      const ColumnTexts keys{*result, 0, CellText::kEsJson};
      const auto counts = ColumnValues<int64_t>(*result, 1);
      const auto rows = keys.size();
      int64_t shown = 0;
      const int64_t all =
        rows > 0 ? ColumnValues<int64_t>(*result, 2).front() : 0;
      std::optional<connector::EsDateFormat> format;
      if (type == "date") {
        format.emplace(agg.format);
      }
      sdb::utils::JsonBuilder bucket_sb;
      for (duckdb::idx_t row = 0; row < rows; ++row) {
        if (row > 0) {
          bucket_sb.AppendRaw(",");
        }
        bucket_sb.AppendRaw(R"({"key":)");
        if (type == "boolean") {
          bucket_sb.AppendRaw(keys[row] == "true"
                                ? R"(1,"key_as_string":"true")"
                                : R"(0,"key_as_string":"false")");
        } else {
          bucket_sb.AppendRaw(keys[row]);
        }
        if (int64_t ms = 0; format && absl::SimpleAtoi(keys[row], &ms)) {
          bucket_sb.AppendRaw(R"(,"key_as_string":)");
          AppendDate(bucket_sb, *format, ms);
        }
        bucket_sb.AppendRaw(R"(,"doc_count":)");
        const auto count = counts[row];
        shown += count;
        bucket_sb.Append(count);
        bucket_sb.AppendRaw("}");
      }
      sb.AppendRaw(R"({"doc_count_error_upper_bound":0,)"
                   R"("sum_other_doc_count":)");
      sb.Append(all - shown);
      sb.AppendRaw(R"(,"buckets":[)");
      sb.AppendRaw(std::string_view{bucket_sb.View()});
      sb.AppendRaw("]}");
      co_return true;
    }
    case Aggregation::Kind::kDateHistogram: {
      const auto keys = ColumnValues<int64_t>(*result, 0);
      const auto counts = ColumnValues<int64_t>(*result, 1);
      const connector::EsDateFormat format{agg.format};
      sb.AppendRaw(R"({"buckets":[)");
      for (size_t row = 0; row < keys.size(); ++row) {
        if (row > 0) {
          sb.AppendRaw(",");
        }
        sb.AppendRaw(R"({"key_as_string":)");
        AppendDate(sb, format, keys[row]);
        sb.AppendRaw(R"(,"key":)");
        sb.Append(keys[row]);
        sb.AppendRaw(R"(,"doc_count":)");
        sb.Append(counts[row]);
        sb.AppendRaw("}");
      }
      sb.AppendRaw("]}");
      co_return true;
    }
    case Aggregation::Kind::kStats: {
      static constexpr std::string_view kNames[] = {"count", "min", "max",
                                                    "avg", "sum"};
      const bool empty = ColumnValues<int64_t>(*result, 0).front() == 0;
      if (type == "date" &&
          RefusesSum(agg, ColumnValues<double>(*result, 4).front(), writer)) {
        co_return false;
      }
      sb.StartObject();
      for (size_t i = 0; i < std::size(kNames); ++i) {
        if (i > 0) {
          sb.Comma();
        }
        sb.AppendQuoted(kNames[i]);
        sb.Colon();
        const ColumnTexts value{*result, i, CellText::kEsJson};
        sb.AppendRaw(value[0]);
      }
      for (size_t i = 1; labeled && !empty && i < std::size(kNames); ++i) {
        sb.Comma();
        sb.AppendQuoted(absl::StrCat(kNames[i], "_as_string"));
        sb.Colon();
        const auto value = ColumnValues<double>(*result, i).front();
        if (type == "date") {
          AppendMetricDate(sb, agg, value);
        } else if (type == "unsigned_long") {
          sb.Append(value);
        } else {
          sb.AppendRaw(value == 0 ? "false" : "true");
        }
      }
      sb.EndObject();
      co_return true;
    }
    case Aggregation::Kind::kMissing:
    case Aggregation::Kind::kFilter:
      sb.AppendRaw(R"({"doc_count":)");
      sb.Append(ColumnValues<int64_t>(*result, 0).front());
      sb.EndObject();
      co_return true;
    case Aggregation::Kind::kFilters: {
      using enum Aggregation::Buckets;
      sb.AppendRaw(agg.buckets == kKeyed ? R"({"buckets":{)"
                                         : R"({"buckets":[)");
      for (size_t i = 0; i < result->ColumnCount(); ++i) {
        if (i > 0) {
          sb.Comma();
        }
        const auto& key =
          i < agg.filters.size() ? agg.filters[i].key : *agg.other;
        if (agg.buckets == kKeyed) {
          sb.AppendQuoted(key);
          sb.AppendRaw(R"(:{"doc_count":)");
        } else if (agg.buckets == kListed) {
          sb.AppendRaw(R"({"key":)");
          sb.AppendQuoted(key);
          sb.AppendRaw(R"(,"doc_count":)");
        } else {
          sb.AppendRaw(R"({"doc_count":)");
        }
        sb.Append(ColumnValues<int64_t>(*result, i).front());
        sb.EndObject();
      }
      sb.AppendRaw(agg.buckets == kKeyed ? "}}" : "]}");
      co_return true;
    }
    default: {
      const ColumnTexts value{*result, 0, CellText::kEsJson};
      sb.AppendRaw(R"({"value":)");
      sb.AppendRaw(value[0]);
      const bool counts = agg.kind == Aggregation::Kind::kValueCount ||
                          agg.kind == Aggregation::Kind::kCardinality;
      if (!counts && !value.IsNull(0) && labeled) {
        const auto number = ColumnValues<double>(*result, 0).front();
        if (type == "date" && RefusesSum(agg, number, writer)) {
          co_return false;
        }
        sb.AppendRaw(R"(,"value_as_string":)");
        if (type == "date") {
          AppendMetricDate(sb, agg, number);
        } else if (type == "unsigned_long") {
          sb.AppendQuoted(connector::EsDoubleText(number));
        } else {
          sb.AppendRaw(number == 0 ? R"("false")" : R"("true")");
        }
      }
      sb.AppendRaw("}");
      co_return true;
    }
  }
}

}  // namespace sdb::network::http::es
