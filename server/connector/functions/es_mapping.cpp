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

#include "connector/functions/es_mapping.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/container/inlined_vector.h>
#include <absl/hash/hash.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>
#include <simdutf.h>

#include <algorithm>
#include <array>
#include <deque>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector_operations/binary_executor.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/function/scalar/string_functions.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

#include "catalog/session.hpp"
#include "catalog/transactions.hpp"
#include "connector/functions/es_analyzer.hpp"
#include "connector/functions/es_common.hpp"
#include "connector/functions/es_doc.hpp"
#include "connector/functions/es_geo.hpp"
#include "connector/functions/es_number.hpp"
#include "connector/functions/es_similarity.hpp"
#include "connector/functions/es_vector.hpp"
#include "search/store.hpp"
#include "server/utils/simdjson_sink.hpp"
#include "utils/json_builder.hpp"

namespace sdb::connector {
namespace {

using JsonType = simdjson::ondemand::json_type;

constexpr size_t kMaxFields = 1000;

bool IsEmptyArray(simdjson::ondemand::value& value) {
  if (value.type() != JsonType::array) {
    return false;
  }
  simdjson::ondemand::array array = value.get_array();
  if (!array.is_empty()) {
    RefuseEsMapping("expected an object, got an array");
  }
  return true;
}

std::string ParseDynamic(simdjson::ondemand::value value) {
  const JsonType type = value.type();
  if (type == JsonType::boolean) {
    return value.get_bool().value() ? "true" : "false";
  }
  if (type == JsonType::string) {
    const std::string_view mode = value.get_string();
    if (mode == "true" || mode == "false") {
      return std::string{mode};
    }
    if (absl::EqualsIgnoreCase(mode, "strict")) {
      return "strict";
    }
    if (absl::EqualsIgnoreCase(mode, "runtime")) {
      RefuseEsMapping("[dynamic] value [runtime] is not supported yet");
    }
  }
  RefuseEsMapping(absl::StrCat(
    "Could not convert [dynamic] to a dynamic parameter: unknown value [",
    absl::StripTrailingAsciiWhitespace(value.raw_json_token()), "]"));
}

std::string ParseIgnoreAbove(std::string_view field, std::string_view token) {
  int32_t limit = -1;
  if (!absl::SimpleAtoi(token, &limit) || limit < 0) {
    RefuseEsMapping(absl::StrCat("[ignore_above] of field [", field,
                                 "] must be a non-negative 32-bit integer"));
  }
  return absl::StrCat(limit);
}

struct FieldParameter {
  std::string_view name;
  std::string_view types;
};

// The parameters Elasticsearch knows, with the initials of the types that have
// them, see kEsTypes.
constexpr auto kFieldParameters = std::to_array<FieldParameter>({
  {"analyzer", "T"},
  {"coerce", "LFSHC"},
  {"copy_to", "KTLFBDSHUCMOWINAGV"},
  {"dims", "V"},
  {"doc_values", "KTLFBDSHUCMINAG"},
  {"eager_global_ordinals", "KT"},
  {"element_type", "V"},
  {"fielddata", "T"},
  {"fielddata_frequency_filter", "T"},
  {"fields", "KTLFBDSHUCMOWINAGV"},
  {"format", "DN"},
  {"ignore_above", "KW"},
  {"ignore_malformed", "LFBDSHUCING"},
  {"ignore_z_value", "G"},
  {"index", "KTLFBDSHUCMINGV"},
  {"index_options", "KTV"},
  {"index_phrases", "T"},
  {"index_prefixes", "T"},
  {"locale", "DN"},
  {"meta", "KTLFBDSHUCMOWINAGV"},
  {"norms", "KT"},
  {"normalizer", "K"},
  {"null_value", "KLFBDSHUCWING"},
  {"on_script_error", "KLFBDSHING"},
  {"position_increment_gap", "T"},
  {"scaling_factor", "C"},
  {"script", "KLFBDING"},
  {"search_analyzer", "T"},
  {"search_quote_analyzer", "T"},
  {"similarity", "KTV"},
  {"split_queries_on_whitespace", "K"},
  {"store", "KTLFBDSHUCINAG"},
  {"synthetic_source_keep", "KTLFBDSHUCMOWINAGV"},
  {"term_vector", "T"},
  {"time_series_dimension", "KLFBSHUIG"},
  {"time_series_metric", "LFSHUCG"},
  {"value", "O"},
});

// What the parameters that would change a result have to be.
constexpr auto kFixedParameters = std::to_array<FieldParameter>({
  {"element_type", "float"},
  {"fielddata", "false"},
  {"fielddata_frequency_filter", ""},
  {"ignore_z_value", "true"},
  {"locale", "en"},
  {"on_script_error", ""},
  {"script", ""},
  {"split_queries_on_whitespace", "false"},
  {"time_series_dimension", "false"},
});

// The parameters that a mapping keeps and shows, with their default.
constexpr auto kKeptParameters = std::to_array<FieldParameter>({
  {"analyzer", "default"},
  {"coerce", "true"},
  {"copy_to", "[]"},
  {"dims", ""},
  {"doc_values", "true"},
  {"eager_global_ordinals", "false"},
  {"format", kEsDateFormat},
  {"ignore_above", kEsNoIgnoreAbove},
  {"ignore_malformed", "false"},
  {"index", "true"},
  {"index_options", "docs"},
  {"index_phrases", "false"},
  {"index_prefixes", "null"},
  {"meta", ""},
  {"normalizer", "null"},
  {"norms", "false"},
  {"null_value", "null"},
  {"position_increment_gap", "100"},
  {"scaling_factor", ""},
  {"search_analyzer", "default"},
  {"search_quote_analyzer", "default"},
  {"similarity", "null"},
  {"store", "false"},
  {"synthetic_source_keep", ""},
  {"term_vector", "no"},
  {"time_series_metric", "null"},
  {"value", ""},
});

struct TypeDefault {
  std::string_view type;
  std::string_view parameter;
  std::string_view value;
};

// Where they differ.
constexpr auto kTypeDefaults = std::to_array<TypeDefault>({
  {"binary", "doc_values", "false"},
  {"date_nanos", "format", kEsNanosFormat},
  {kEsVectorType, "index", ""},
  {kEsVectorType, "index_options", ""},
  {kEsVectorType, "similarity", ""},
  {"text", "doc_values", "false"},
  {"text", "index_options", "positions"},
  {"text", "norms", "true"},
});

constexpr auto kTextParameters = std::to_array<std::string_view>({
  "analyzer",
  "format",
  "index_options",
  "normalizer",
  "path",
  "search_analyzer",
  "search_quote_analyzer",
  "similarity",
  "synthetic_source_keep",
  "term_vector",
  "time_series_metric",
  "value",
});

constexpr auto kNullParameters = std::to_array<std::string_view>(
  {"index_prefixes", "normalizer", "similarity", "time_series_metric"});

bool IsJsonFloat(std::string_view token) {
  return token.find_first_of(".eE") != std::string_view::npos;
}

// A type that only its tag tells apart has the column of another.
struct TypeEntry {
  std::string_view name;
  duckdb::LogicalTypeId column;
  char initial;
  bool tagged = false;
};

constexpr auto kEsTypes = std::to_array<TypeEntry>({
  {"binary", duckdb::LogicalTypeId::VARCHAR, 'A', true},
  {"boolean", duckdb::LogicalTypeId::BOOLEAN, 'B'},
  {"byte", duckdb::LogicalTypeId::TINYINT, 'S'},
  {"constant_keyword", duckdb::LogicalTypeId::VARCHAR, 'O', true},
  {"date", duckdb::LogicalTypeId::TIMESTAMP, 'D'},
  {"date_nanos", duckdb::LogicalTypeId::TIMESTAMP_NS, 'N'},
  {kEsVectorType, duckdb::LogicalTypeId::ARRAY, 'V', true},
  {"double", duckdb::LogicalTypeId::DOUBLE, 'F'},
  {"float", duckdb::LogicalTypeId::FLOAT, 'F'},
  {"geo_point", duckdb::LogicalTypeId::STRUCT, 'G', true},
  {"half_float", duckdb::LogicalTypeId::FLOAT, 'H', true},
  {"integer", duckdb::LogicalTypeId::INTEGER, 'L'},
  {"ip", duckdb::LogicalTypeId::STRUCT, 'I', true},
  {"keyword", duckdb::LogicalTypeId::VARCHAR, 'K'},
  {"long", duckdb::LogicalTypeId::BIGINT, 'L'},
  {"match_only_text", duckdb::LogicalTypeId::VARCHAR, 'M', true},
  {"scaled_float", duckdb::LogicalTypeId::DOUBLE, 'C', true},
  {"short", duckdb::LogicalTypeId::SMALLINT, 'S'},
  {"text", duckdb::LogicalTypeId::VARCHAR, 'T'},
  {"unsigned_long", duckdb::LogicalTypeId::UBIGINT, 'U'},
  {"wildcard", duckdb::LogicalTypeId::VARCHAR, 'W', true},
});

const TypeEntry* FindType(std::string_view name) {
  const auto it = absl::c_find_if(
    kEsTypes, [&](const TypeEntry& entry) { return entry.name == name; });
  return it == kEsTypes.end() ? nullptr : &*it;
}

void CheckType(std::string_view field, std::string_view type) {
  if (!FindType(type)) {
    RefuseEsMapping(absl::StrCat("No handler for type [", type,
                                 "] declared on field [", field, "]"));
  }
}

std::string_view Token(simdjson::ondemand::value& value) {
  return absl::StripAsciiWhitespace(std::string_view{value.raw_json()});
}

std::string_view Unquoted(std::string_view token) {
  return token.size() > 1 && token.front() == '"'
           ? token.substr(1, token.size() - 2)
           : token;
}

std::string ParseBoolean(std::string_view token) {
  if (token != "true" && token != "false") {
    RefuseEsMapping(absl::StrCat("Failed to parse value [", token,
                                 "] as only [true] or [false] are allowed."));
  }
  return std::string{token};
}

std::string ParseScalingFactor(std::string_view token) {
  double factor = 0;
  if (!absl::SimpleAtod(token, &factor)) {
    RefuseEsMapping(absl::StrCat("For input string: \"", token, "\""));
  }
  if (!(factor > 0) || !std::isfinite(factor)) {
    RefuseEsMapping(
      absl::StrCat("[scaling_factor] must be a positive number, got [",
                   EsDoubleText(factor), "]"));
  }
  return EsDoubleText(factor);
}

std::string ParseChoice(std::string_view parameter, std::string_view token,
                        std::span<const std::string_view> accepted) {
  if (!absl::c_linear_search(accepted, token)) {
    RefuseEsMapping(absl::StrCat("Unknown value [", token, "] for field [",
                                 parameter, "] - accepted values are [",
                                 absl::StrJoin(accepted, ", "), "]"));
  }
  return std::string{token};
}

std::string ParseIndexPrefixes(std::string_view name, std::string_view token) {
  utils::JsonParser json;
  simdjson::ondemand::object given;
  if (json.Parse(token) != simdjson::SUCCESS ||
      json.Document().get_object().get(given) != simdjson::SUCCESS) {
    RefuseEsMapping(
      absl::StrCat("[index_prefixes] on field [", name, "] must be an object"));
  }
  int32_t least = 2;
  int32_t most = 5;
  for (auto entry : given) {
    const std::string_view key = entry.unescaped_key();
    simdjson::ondemand::value value = entry.value();
    const auto text = Unquoted(Token(value));
    if (key != "min_chars" && key != "max_chars") {
      RefuseEsMapping(absl::StrCat("Mapping definition for [", name,
                                   "] has unsupported parameters:  [", key,
                                   " : ", text, "]"));
    }
    if (!absl::SimpleAtoi(text, key == "min_chars" ? &least : &most)) {
      RefuseEsMapping(absl::StrCat("For input string: \"", text, "\""));
    }
  }
  if (least > most) {
    RefuseEsMapping(absl::StrCat("min_chars [", least,
                                 "] must be less than max_chars [", most, "]"));
  }
  if (least < 1) {
    RefuseEsMapping(
      absl::StrCat("min_chars [", least, "] must be greater than zero"));
  }
  if (most >= 20) {
    RefuseEsMapping(
      absl::StrCat("max_chars [", most, "] must be less than 20"));
  }
  return absl::StrCat(R"({"min_chars":)", least, R"(,"max_chars":)", most, "}");
}

std::string ParsePositionGap(std::string_view token) {
  int32_t gap = 0;
  if (!absl::SimpleAtoi(token, &gap)) {
    RefuseEsMapping(absl::StrCat("For input string: \"", token, "\""));
  }
  if (gap < 0) {
    RefuseEsMapping(absl::StrCat(
      "[position_increment_gap] must be positive, got [", gap, "]"));
  }
  return absl::StrCat(gap);
}

// The other types take one in Elasticsearch, but aren't read here.
bool HasNullValue(std::string_view type) {
  static constexpr auto kTypes = std::to_array<std::string_view>(
    {"boolean", "date", "double", "float", "integer", "keyword", "long"});
  return absl::c_binary_search(kTypes, type);
}

// As the mapping shows it.
std::string ParseNullValue(std::string_view name, const EsFieldMapping& field,
                           std::string_view token) {
  const auto text = Unquoted(token);
  utils::JsonBuilder quoted;
  if (token.starts_with('"')) {
    quoted.AppendRaw(token);
  } else {
    quoted.AppendQuoted(token);
  }
  if (field.type == "keyword") {
    return std::string{quoted.View()};
  }
  if (field.type == "boolean") {
    return ParseBoolean(text);
  }
  if (field.type == "date") {
    const auto format = EsParameterValue("format", "date", field.Get("format"));
    duckdb::timestamp_t parsed;
    if (!EsDateFormat{format}.Read(text, parsed)) {
      RefuseEsMapping(absl::StrCat(
        "Error parsing [null_value] on field [", name,
        "]: failed to parse date field [", text, "] with format [",
        field.Get("format").empty() ? "strict_date_optional_time||epoch_millis"
                                    : format,
        "]"));
    }
    return std::string{quoted.View()};
  }
  double number = 0;
  if (!absl::SimpleAtod(text, &number) || !std::isfinite(number)) {
    RefuseEsMapping(absl::StrCat("For input string: \"", text, "\""));
  }
  if (field.type == "long" || field.type == "integer") {
    if (number != std::trunc(number)) {
      RefuseEsMapping(absl::StrCat("Value [", text, "] has a decimal part"));
    }
    int64_t whole = 0;
    if (!absl::SimpleAtoi(text, &whole)) {
      if (!(std::abs(number) < 0x1p63)) {
        whole = std::numeric_limits<int64_t>::max();
      } else {
        whole = static_cast<int64_t>(number);
      }
    }
    if (std::abs(number) >= 0x1p63 ||
        (field.type == "integer" && whole != static_cast<int32_t>(whole))) {
      RefuseEsMapping(
        absl::StrCat("Value [", text, "] is out of range for ",
                     field.type == "long" ? "a long" : "an integer"));
    }
    return absl::StrCat(whole);
  }
  std::array<char, 32> shortest;
  const auto end =
    field.type == "float"
      ? std::to_chars(shortest.data(), shortest.data() + shortest.size(),
                      static_cast<float>(number))
          .ptr
      : std::to_chars(shortest.data(), shortest.data() + shortest.size(),
                      number)
          .ptr;
  std::string shown{shortest.data(), end};
  if (!IsJsonFloat(shown)) {
    shown += ".0";
  }
  return shown;
}

std::string ParseCopyTo(simdjson::ondemand::value value) {
  utils::JsonBuilder sb;
  std::string_view separator = "[";
  const auto add = [&](simdjson::ondemand::value target) {
    sb.AppendRaw(std::exchange(separator, ","));
    if (target.type() == JsonType::string) {
      sb.AppendQuoted(std::string_view{target.get_string()});
    } else {
      sb.AppendQuoted(Token(target));
    }
  };
  if (value.type() != JsonType::array) {
    if (value.type() == JsonType::null) {
      return "null";
    }
    add(value);
  } else {
    for (simdjson::ondemand::value target : value.get_array()) {
      add(target);
    }
    if (separator == "[") {
      sb.AppendRaw(separator);
    }
  }
  sb.AppendRaw("]");
  return std::string{sb.View()};
}

// The value of a parameter as the mapping keeps it.
std::string ParseParameter(std::string_view key, std::string_view name,
                           const EsFieldMapping& field,
                           std::string_view token) {
  const auto text = Unquoted(token);
  if (key == "ignore_above") {
    return ParseIgnoreAbove(name, text);
  }
  if (key == "scaling_factor") {
    return ParseScalingFactor(text);
  }
  if (key == "meta" || key == "format" || key == "copy_to" || key == "value" ||
      key == "dims" ||
      (key == "index_options" && field.type == kEsVectorType)) {
    return std::string{token};
  }
  if (key == "null_value") {
    return ParseNullValue(name, field, token);
  }
  if (key == "index_prefixes") {
    return ParseIndexPrefixes(name, token);
  }
  if (key == "position_increment_gap") {
    return ParsePositionGap(text);
  }
  if (key == "index_options") {
    static constexpr auto kAccepted = std::to_array<std::string_view>(
      {"positions", "docs", "freqs", "offsets"});
    const std::span accepted{kAccepted};
    return ParseChoice(
      key, text, field.type == "text" ? accepted : accepted.subspan(1, 2));
  }
  if (key == "term_vector") {
    static constexpr auto kAccepted = std::to_array<std::string_view>(
      {"no", "yes", "with_positions", "with_offsets", "with_positions_offsets",
       "with_positions_payloads", "with_positions_offsets_payloads"});
    return ParseChoice(key, text, kAccepted);
  }
  if (key == "synthetic_source_keep") {
    static constexpr auto kAccepted =
      std::to_array<std::string_view>({"none", "arrays", "all"});
    return ParseChoice(key, text, kAccepted);
  }
  if (key == "time_series_metric") {
    if (text == "counter") {
      RefuseEsMapping(absl::StrCat("[time_series_metric] on field [", name,
                                   "] is not supported yet: [counter]"));
    }
    static constexpr auto kAccepted =
      std::to_array<std::string_view>({"gauge", "counter"});
    return ParseChoice(key, text, kAccepted);
  }
  return absl::c_linear_search(kTextParameters, key) ? std::string{text}
                                                     : ParseBoolean(text);
}

// What a parameter needs of the index of its field.
void CheckIndexed(std::string_view name, const EsFieldMapping& field) {
  for (const std::string_view key : {"index_phrases", "index_prefixes"}) {
    if (!field.Get(key).empty() && !field.Indexed()) {
      RefuseEsMapping(
        absl::StrCat("Cannot set ", key, " on unindexed field [", name, "]"));
    }
  }
  const auto options = field.Get("index_options");
  if (!field.Get("index_phrases").empty() &&
      (options == "docs" || options == "freqs")) {
    RefuseEsMapping(absl::StrCat("Cannot set index_phrases on field [", name,
                                 "] if positions are not enabled"));
  }
}

// A search analyzer counts only if it differs from the one before it.
void ReduceAnalyzers(EsFieldMapping& field) {
  std::string previous{
    EsParameterValue("analyzer", field.type, field.Get("analyzer"))};
  bool differs = false;
  for (const std::string_view parameter :
       {"search_analyzer", "search_quote_analyzer"}) {
    const auto it = field.parameters.find(parameter);
    if (it != field.parameters.end()) {
      differs |= it->second != previous;
      previous = it->second;
    }
  }
  if (!differs) {
    field.parameters.erase("search_analyzer");
    field.parameters.erase("search_quote_analyzer");
    return;
  }
  const auto analyzer =
    field.parameters.try_emplace("analyzer", "default").first->second;
  const auto search =
    field.parameters.try_emplace("search_analyzer", analyzer).first->second;
  if (field.Get("search_quote_analyzer") == search) {
    field.parameters.erase("search_quote_analyzer");
  }
}

void CheckFormat(std::string_view field, std::string_view format) {
  try {
    EsDateFormat{format};
  } catch (const irs::SqlException& error) {
    RefuseEsMapping(absl::StrCat("Error parsing [format] on field [", field,
                                 "]: ", error.error().errmsg));
  }
}

EsFieldMapping ParseField(std::string_view name,
                          simdjson::ondemand::value value,
                          std::string_view default_type,
                          std::string_view subfield = {});

void ParseSubfields(std::string_view name, simdjson::ondemand::value value,
                    EsFieldMapping& out) {
  if (IsEmptyArray(value)) {
    return;
  }
  for (auto sub : value.get_object()) {
    const std::string sub_name{std::string_view{sub.unescaped_key()}};
    const auto path = absl::StrCat(name, ".", sub_name);
    if (absl::StrContains(sub_name, '.')) {
      RefuseEsMapping(absl::StrCat("Field name [", sub_name,
                                   "] which is a multi field of [", name,
                                   "] cannot contain '.'"));
    }
    auto field = ParseField(path, sub.value(), {}, sub_name);
    if (field.type != "keyword" && field.type != "text" &&
        field.type != "wildcard") {
      RefuseEsMapping(absl::StrCat("type [", field.type, "] on field [", path,
                                   "] is not supported yet: a subfield can "
                                   "only be a [keyword], a [text] or a "
                                   "[wildcard]"));
    }
    out.fields.insert_or_assign(sub_name, std::move(field));
  }
}

EsFieldMapping ParseField(std::string_view name,
                          simdjson::ondemand::value value,
                          std::string_view default_type,
                          std::string_view subfield) {
  if (value.type() != JsonType::object) {
    RefuseEsMapping(
      absl::StrCat("Expected map for property [fields] on field [", name, "]"));
  }
  EsFieldMapping field;
  bool object = false;
  bool disabled = false;
  std::map<std::string, std::string, std::less<>> given;
  for (auto param : value.get_object()) {
    const std::string_view key = param.unescaped_key();
    if (key == "type") {
      field.type = std::string_view{param.value().get_string()};
    } else if (key == "format") {
      given.insert_or_assign(
        "format", std::string{std::string_view{param.value().get_string()}});
    } else if (key == "value") {
      simdjson::ondemand::value constant = param.value();
      const JsonType type = constant.type();
      if (type != JsonType::string && type != JsonType::number) {
        RefuseEsMapping(absl::StrCat("Property [value] on field [", name,
                                     "] must be a number or a string, but got ",
                                     "[", Token(constant), "]"));
      }
      auto text = type == JsonType::string
                    ? std::string{std::string_view{constant.get_string()}}
                    : std::string{Token(constant)};
      if (text.empty()) {
        RefuseEsMapping(absl::StrCat("an empty [value] on field [", name,
                                     "] is not supported yet"));
      }
      given.insert_or_assign("value", std::move(text));
    } else if (key == "path") {
      simdjson::ondemand::value path = param.value();
      given.insert_or_assign("path", std::string{Unquoted(Token(path))});
    } else if (key == "copy_to") {
      if (!subfield.empty()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("[copy_to] may not be used to copy from a multi-field: [",
                  name, "]"));
      }
      given.insert_or_assign("copy_to", ParseCopyTo(param.value()));
    } else if (key == "fields") {
      if (!subfield.empty()) {
        RefuseEsMapping(absl::StrCat(
          "Encountered a multi-field [", subfield,
          "] which itself contains a multi-field. Defining chained "
          "multi-fields is not supported."));
      }
      ParseSubfields(name, param.value(), field);
    } else if (key == "enabled") {
      simdjson::ondemand::value enabled = param.value();
      disabled = Unquoted(Token(enabled)) == "false";
      object = true;
    } else if (key == "properties") {
      object = true;
      disabled = false;
      break;
    } else {
      std::string other{key};
      simdjson::ondemand::value token = param.value();
      given.insert_or_assign(std::move(other), std::string{Token(token)});
    }
  }
  if (field.type.empty()) {
    field.type = object ? kEsDisabledType : default_type;
  }
  if (field.type == kEsDisabledType && !disabled) {
    RefuseEsMapping(absl::StrCat("the object [", name,
                                 "] is not supported yet: an object can only "
                                 "have [enabled] set to false"));
  }
  if (field.type.empty()) {
    RefuseEsMapping(absl::StrCat("No type specified for field [", name, "]"));
  }
  if (field.type == kEsAliasType) {
    if (!subfield.empty()) {
      RefuseEsMapping("Type [alias] cannot be used in multi field");
    }
    for (const auto& [key, token] : given) {
      if (key != "path") {
        RefuseEsMapping(absl::StrCat("Mapping definition for [", name,
                                     "] has unsupported parameters:  [", key,
                                     " : ", Unquoted(token), "]"));
      }
    }
    if (!field.fields.empty()) {
      RefuseEsMapping(absl::StrCat("Mapping definition for [", name,
                                   "] has unsupported parameters:  [fields]"));
    }
    if (given.empty() || given.begin()->second == "null") {
      RefuseEsMapping(absl::StrCat(
        "The [path] property must be specified for field [", name, "]."));
    }
    field.parameters = std::move(given);
    return field;
  }
  if (field.type != kEsDisabledType) {
    CheckType(name, field.type);
  }
  if (object && field.type != kEsDisabledType) {
    given.emplace("enabled", disabled ? "false" : "true");
  }
  for (const auto& [key, token] : given) {
    const auto known = absl::c_find_if(
      kFieldParameters, [&](const auto& entry) { return entry.name == key; });
    if (field.type == kEsDisabledType || known == kFieldParameters.end() ||
        !absl::StrContains(known->types, FindType(field.type)->initial)) {
      RefuseEsMapping(absl::StrCat("Mapping definition for [", name,
                                   "] has unsupported parameters:  [", key,
                                   " : ", Unquoted(token), "]"));
    }
    const auto fixed = absl::c_find_if(
      kFixedParameters, [&](const auto& entry) { return entry.name == key; });
    if (fixed != kFixedParameters.end() && fixed->types != Unquoted(token)) {
      RefuseEsMapping(
        absl::StrCat("[", key, "] on field [", name, "] is not supported yet"));
    }
    if (token == "null" && key != "null_value" && key != "value") {
      if (absl::c_linear_search(kNullParameters, key)) {
        continue;
      }
      RefuseEsMapping(absl::StrCat("[", key, "] on mapper [", name,
                                   "] of type [", field.type,
                                   "] must not have a [null] value"));
    }
    const auto kept = absl::c_find_if(
      kKeptParameters, [&](const auto& entry) { return entry.name == key; });
    if (kept == kKeptParameters.end() ||
        (key == "null_value" && token == "null")) {
      continue;
    }
    if ((key == "null_value" &&
         (!subfield.empty() || !HasNullValue(field.type))) ||
        (key == "copy_to" && field.type == kEsVectorType && token != "[]")) {
      RefuseEsMapping(
        absl::StrCat("[", key, "] on field [", name, "] is not supported yet"));
    }
    auto normalized = ParseParameter(key, name, field, token);
    if (normalized == EsParameterValue(key, field.type, {}) &&
        !key.starts_with("search_") && key != "coerce" &&
        key != "ignore_malformed") {
      continue;
    }
    if (key == "format") {
      CheckFormat(name, normalized);
    }
    field.parameters.emplace(key, std::move(normalized));
  }
  CheckIndexed(name, field);
  ReduceAnalyzers(field);
  if (field.type == kEsVectorType) {
    CompleteEsVector(name, field);
  }
  if (field.type == "scaled_float" && field.Get("scaling_factor").empty()) {
    RefuseEsMapping("Field [scaling_factor] is required");
  }
  if (field.type == "binary" && field.Get("doc_values") == "true") {
    RefuseEsMapping(absl::StrCat("[doc_values] on the binary field [", name,
                                 "] is not supported yet"));
  }
  if (!field.fields.empty() && field.type != "keyword" &&
      field.type != "text" && field.type != "match_only_text" &&
      field.type != "wildcard") {
    RefuseEsMapping(absl::StrCat(
      "field [", name, ".", field.fields.begin()->first,
      "] under a field of type [", field.type, "] is not supported yet"));
  }
  return field;
}

struct Default {
  std::string_view name;
  std::string_view value;
};

void ParseRootParameter(std::string_view key, simdjson::ondemand::value value,
                        EsTypeMapping& out) {
  const auto unsupported = [&](std::string_view parameter) {
    RefuseEsMapping(absl::StrCat("[", parameter, "] is not supported yet"));
  };
  if (key == "_source" || key == "_routing" || key == "_id" ||
      key == "_data_stream_timestamp") {
    for (auto entry : value.get_object()) {
      const std::string name{std::string_view{entry.unescaped_key()}};
      simdjson::ondemand::value given = entry.value();
      const auto token = Unquoted(Token(given));
      const auto path = absl::StrCat(key, ".", name);
      if (key == "_source" && name == "mode") {
        continue;
      }
      static constexpr auto kMetadata = std::to_array<Default>({
        {"_data_stream_timestamp.enabled", "false"},
        {"_routing.required", "false"},
        {"_source.enabled", "true"},
        {"_source.excludes", "[]"},
        {"_source.includes", "[]"},
      });
      const auto known = absl::c_find_if(
        kMetadata, [&](const Default& entry) { return entry.name == path; });
      if (known == kMetadata.end()) {
        RefuseEsMapping(absl::StrCat("unknown parameter [", name,
                                     "] on metadata field [", key, "]"));
      }
      if (token != known->value) {
        unsupported(path);
      }
    }
    return;
  }
  const auto token = Token(value);
  if (key == "_meta") {
    if (!token.starts_with('{')) {
      RefuseEsMapping("[_meta] must be an object");
    }
    out.tags[kEsMetaTag] = token;
    return;
  }
  if (key == "date_detection") {
    const auto detect = Unquoted(token);
    if (detect != "true" && detect != "false") {
      RefuseEsMapping("Could not convert [date_detection] to boolean");
    }
    out.tags[kEsDateDetectionTag] = detect;
    return;
  }
  if (key == "dynamic_templates") {
    out.tags[kEsTemplatesTag] = token;
    return;
  }
  static constexpr auto kDefaults = std::to_array<Default>({
    {"dynamic_date_formats", "[]"},
    {"enabled", "true"},
    {"numeric_detection", "false"},
    {"runtime", "{}"},
    {"subobjects", "true"},
  });
  const auto known = absl::c_find_if(
    kDefaults, [&](const Default& entry) { return entry.name == key; });
  if (known == kDefaults.end()) {
    RefuseEsMapping(
      absl::StrCat("Root mapping definition has unsupported parameters:  [",
                   key, " : ", token, "]"));
  }
  if (Unquoted(token) != known->value) {
    unsupported(key);
  }
}

struct MatchType {
  std::string_view name;
  std::string_view mapped;
};

constexpr std::string_view kObject = "object";

// What match_mapping_type calls a value, and the type it gets by default.
constexpr auto kMatchTypes = std::to_array<MatchType>({
  {"boolean", "boolean"},
  {"date", "date"},
  {"double", "float"},
  {"long", "long"},
  {"string", "text"},
  {"binary", ""},
  {kObject, ""},
});

class DynamicTemplates {
 public:
  explicit DynamicTemplates(std::string_view text) {
    try {
      Parse(text);
    } catch (const simdjson::simdjson_error& error) {
      RefuseEsMapping(
        absl::StrCat("[dynamic_templates] is malformed: ", error.what()));
    }
  }

  // The mapping of the first template that matches a field.
  std::optional<EsFieldMapping> Find(std::string_view name,
                                     const MatchType& type) const {
    const auto matches = [&](const Template& candidate) {
      const auto any = [&](std::string_view condition, bool otherwise) {
        const auto it = candidate.conditions.find(condition);
        if (it == candidate.conditions.end()) {
          return otherwise;
        }
        const auto text =
          condition.ends_with("_mapping_type") ? type.name : name;
        return absl::c_any_of(it->second, [&](std::string_view pattern) {
          return MatchesPattern(pattern, text);
        });
      };
      return any("match", true) && any("path_match", true) &&
             any("match_mapping_type", true) && !any("unmatch", false) &&
             !any("path_unmatch", false) && !any("unmatch_mapping_type", false);
    };
    const auto it = absl::c_find_if(_templates, matches);
    if (it == _templates.end() ||
        (type.name == kObject && !it->mapping.contains("\"geo_point\"") &&
         !it->mapping.contains(kEsVectorType))) {
      return std::nullopt;
    }
    return Map(*it, name, type);
  }

  void Check(const EsAnalyzers& analyzers,
             const EsSimilarities& similarities) const {
    for (const auto& entry : _templates) {
      std::string reason;
      const auto types = entry.conditions.find("match_mapping_type");
      const auto fits = [&](const MatchType& type) {
        if (types != entry.conditions.end() &&
            absl::c_none_of(types->second, [&](std::string_view pattern) {
              return MatchesPattern(pattern, type.name);
            })) {
          return false;
        }
        try {
          const auto field = Map(entry, entry.name, type);
          if (field.type == "text") {
            analyzers.DictionariesOf(entry.name, field);
          }
          analyzers.NormalizationOf(entry.name, field);
          similarities.ScorerOf(entry.name, field);
          return true;
        } catch (const irs::SqlException& error) {
          if (reason.empty()) {
            reason = error.error().errmsg;
          }
          return false;
        }
      };
      if (absl::c_none_of(kMatchTypes, fits)) {
        RefuseEsMapping(absl::StrCat("dynamic template [", entry.name,
                                     "] is not supported: ", reason));
      }
    }
  }

 private:
  struct Template {
    std::string name;
    std::map<std::string, std::vector<std::string>, std::less<>> conditions;
    std::string mapping;
  };

  static bool MatchesPattern(std::string_view pattern, std::string_view text) {
    const std::vector<std::string_view> parts = absl::StrSplit(pattern, '*');
    if (parts.size() == 1) {
      return pattern == text;
    }
    if (!absl::ConsumePrefix(&text, parts.front()) ||
        !absl::ConsumeSuffix(&text, parts.back())) {
      return false;
    }
    for (const auto part : std::span{parts}.subspan(1, parts.size() - 2)) {
      const auto at = text.find(part);
      if (at == std::string_view::npos) {
        return false;
      }
      text.remove_prefix(at + part.size());
    }
    return true;
  }

  static EsFieldMapping Map(const Template& entry, std::string_view name,
                            const MatchType& type) {
    utils::JsonBuilder quoted;
    quoted.AppendQuoted(name);
    const auto mapping =
      absl::StrReplaceAll(entry.mapping, {{"{name}", Unquoted(quoted.View())},
                                          {"{dynamic_type}", type.mapped},
                                          {"{dynamicType}", type.mapped}});
    try {
      utils::JsonParser json;
      if (const auto ec = json.Parse(mapping); ec != simdjson::SUCCESS) {
        RefuseEsMapping(simdjson::error_message(ec));
      }
      simdjson::ondemand::value value = json.Document().get_value();
      auto field = ParseField(name, value, type.mapped);
      if (field.type == kEsAliasType) {
        RefuseEsMapping(absl::StrCat("a field alias in dynamic template [",
                                     entry.name, "] is not supported yet"));
      }
      return field;
    } catch (const simdjson::simdjson_error& error) {
      RefuseEsMapping(error.what());
    }
  }

  static std::vector<std::string> ReadPatterns(
    simdjson::ondemand::value value) {
    const auto read = [](simdjson::ondemand::value item) {
      return item.type() == JsonType::string
               ? std::string{std::string_view{item.get_string()}}
               : std::string{Token(item)};
    };
    if (value.type() != JsonType::array) {
      return {read(value)};
    }
    std::vector<std::string> patterns;
    for (auto item : value.get_array()) {
      patterns.push_back(read(item.value()));
    }
    return patterns;
  }

  void Parse(std::string_view text) {
    constexpr std::string_view kSyntax =
      "Dynamic template syntax error. An array of named objects is expected.";
    static constexpr auto kConditions = std::to_array<std::string_view>({
      "match",
      "match_mapping_type",
      "path_match",
      "path_unmatch",
      "unmatch",
      "unmatch_mapping_type",
    });
    utils::JsonParser json;
    if (json.Parse(text) != simdjson::SUCCESS ||
        json.Document().type() != JsonType::array) {
      RefuseEsMapping(kSyntax);
    }
    for (auto item : json.Document().get_array()) {
      simdjson::ondemand::value named = item.value();
      if (named.type() != JsonType::object) {
        RefuseEsMapping(kSyntax);
      }
      Template entry;
      size_t names = 0;
      for (auto definition : named.get_object()) {
        ++names;
        entry.name = std::string_view{definition.unescaped_key()};
        for (auto parameter : definition.value().get_object()) {
          const std::string key{std::string_view{parameter.unescaped_key()}};
          simdjson::ondemand::value value = parameter.value();
          if (key == "mapping") {
            entry.mapping = Token(value);
          } else if (absl::c_binary_search(kConditions, key)) {
            entry.conditions.insert_or_assign(key, ReadPatterns(value));
          } else if (key == "runtime" || key == "match_pattern") {
            if (Unquoted(Token(value)) != "simple") {
              RefuseEsMapping(absl::StrCat("[", key, "] of dynamic template [",
                                           entry.name,
                                           "] is not supported yet"));
            }
          } else {
            RefuseEsMapping(
              absl::StrCat("Illegal dynamic template parameter: [", key, "]"));
          }
        }
      }
      if (names != 1) {
        RefuseEsMapping("A dynamic template must be defined with a name");
      }
      if (entry.mapping.empty()) {
        RefuseEsMapping(absl::StrCat("template [", entry.name,
                                     "] must have either mapping or runtime "
                                     "set"));
      }
      CheckTypes(entry);
      _templates.push_back(std::move(entry));
    }
  }

  static void CheckTypes(const Template& entry) {
    for (const auto& [condition, patterns] : entry.conditions) {
      if (!condition.ends_with("_mapping_type")) {
        continue;
      }
      for (const auto& pattern : patterns) {
        if (pattern != "*" &&
            absl::c_none_of(kMatchTypes, [&](const MatchType& type) {
              return type.name == pattern;
            })) {
          RefuseEsMapping(absl::StrCat(
            "No field type matched on [", pattern,
            "], possible values are [object, string, long, double, boolean, "
            "date, binary]"));
        }
      }
    }
  }

  std::vector<Template> _templates;
};

class FieldDiscovery {
 public:
  FieldDiscovery(std::string_view index, const catalog::TableDefinition* table)
    : _index{index} {
    if (!table) {
      return;
    }
    for (const auto& column : table->columns) {
      const auto& name = column.name;
      if (name != kEsIdColumn && name != kEsSourceColumn &&
          name != kEsIgnoredColumn) {
        _known.try_emplace(
          name, column.type,
          EsFieldOptions::Read(
            EsColumnType(column), column.type, &table->tags,
            [&](std::string_view parameter) {
              return EsTag(column, absl::StrCat(kEsParameterTag, parameter));
            }));
        _count += 1 + absl::c_count_if(column.tags, [](const auto& tag) {
                    return absl::StartsWith(tag.first, kEsFieldsTag);
                  });
      }
    }
    _settings = &table->tags;
    if (const auto tag = table->tags.find(kEsDateDetectionTag);
        tag != table->tags.end()) {
      _detects_dates = tag->second == "true";
    }
    if (const auto tag = table->tags.find(kEsTemplatesTag);
        tag != table->tags.end()) {
      _templates.emplace(tag->second);
    }
    _disabled = EsDisabledFields(*table);
    _aliases = EsFieldAliases(*table);
    _dynamic = EsDynamicOf(*table);
    _count += _disabled.size() + _aliases.size();
  }

  void Read(std::string_view source, const char* limit) {
    simdjson::ondemand::object object;
    if (_json.Parse(source, limit - source.data()) != simdjson::SUCCESS ||
        _json.Document().get_object().get(object) != simdjson::SUCCESS) {
      ThrowMalformed();
    }
    Added added;
    Added constants;
    absl::Cleanup forget = [&] {
      for (const auto& [name, field] : constants) {
        _known.at(name).options->rule->constant.clear();
      }
      for (const auto& [name, field] : added) {
        _known.erase(name);
        _disabled.erase(name);
      }
    };
    _seen.clear();
    for (auto member : object) {
      std::string_view name;
      simdjson::ondemand::value value;
      if (member.unescaped_key().get(name) != simdjson::SUCCESS ||
          member.value().get(value) != simdjson::SUCCESS) {
        ThrowMalformed();
      }
      if (!_seen.emplace(name).second) {
        ThrowDuplicateField(name);
      }
      if (IsJsonNull(value)) {
        continue;
      }
      std::optional<EsFieldValue> read;
      const auto* known = ReadField(name, value, read, added, constants);
      if (known && known->options) {
        for (const auto& target : known->options->copy_to) {
          ReadField(target, value, read, added, constants);
        }
      }
    }
    if (!_json.Document().at_end()) {
      ThrowMalformed();
    }
    const auto count =
      absl::c_accumulate(added, _count, [](size_t sum, const auto& field) {
        return sum + 1 + field.second.fields.size();
      });
    if (!added.empty() && count > kMaxFields) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                      ERR_MSG("failed to parse: Limit of total fields [",
                              kMaxFields, "] has been exceeded"));
    }
    std::move(forget).Cancel();
    _count = count;
    _mapping.properties.merge(added);
    _mapping.properties.merge(constants);
  }

  const EsTypeMapping& Mapping() const { return _mapping; }

 private:
  struct Known {
    Known(const duckdb::LogicalType& type,
          std::optional<EsFieldOptions> field_options)
      : value{type, 1}, options{std::move(field_options)} {}

    duckdb::Vector value;
    std::optional<EsFieldOptions> options;
  };

  using Added = std::map<std::string, EsFieldMapping, std::less<>>;

  // Checks the value of a field, whose mapping is added if it has none. Null
  // for a field that is in _source alone.
  const Known* ReadField(std::string_view name, simdjson::ondemand::value value,
                         std::optional<EsFieldValue>& read, Added& added,
                         Added& constants) {
    const auto top = EsTopName(name);
    if (_disabled.contains(top)) {
      return nullptr;
    }
    if (_aliases.contains(top)) {
      ThrowEsAliasWrite(top);
    }
    auto known = _known.find(name);
    const bool unmapped = known == _known.end();
    if (unmapped && !HasEsValue(value)) {
      return nullptr;
    }
    if (unmapped && _dynamic != EsDynamic::True) {
      if (_dynamic == EsDynamic::Strict) {
        RefuseEsStrict(top);
      }
      return nullptr;
    }
    if (!read) {
      read = ReadEsField(value, _index, name);
    }
    if (unmapped) {
      for (const std::string_view part : absl::StrSplit(name, '.')) {
        ValidateEsFieldName(_index, part);
      }
      if (top.size() != name.size() && _known.contains(top)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG("failed to parse field [", top, "] for index [",
                                _index, "]: [", name, "] makes it an object"));
      }
      auto field = top.size() == name.size()
                     ? InferField(name, value, *read)
                     : EsFieldMapping{.type = std::string{kEsDisabledType}};
      if (field.type == kEsDisabledType) {
        _disabled.emplace(top);
        added.try_emplace(std::string{top}, std::move(field));
        return nullptr;
      }
      const auto type = EsTypeToLogical(field);
      known =
        _known
          .try_emplace(name, type,
                       EsFieldOptions::Read(field.type, type, _settings,
                                            [&](std::string_view parameter) {
                                              return field.Get(parameter);
                                            }))
          .first;
      added.try_emplace(std::string{name}, std::move(field));
    }
    auto& [value_of, options] = known->second;
    if (options && options->Is(EsFieldRule::Kind::Constant) &&
        options->rule->constant.empty()) {
      SetConstant(name, value, *read, known->second, added, constants);
      return &known->second;
    }
    if (value_of.GetType().id() != duckdb::LogicalTypeId::VARCHAR ||
        (options && options->rule) || read->type == JsonType::array ||
        read->type == JsonType::object) {
      WriteEsField(value_of, 0, value, *read, _index, name,
                   options ? &*options : nullptr);
    }
    return &known->second;
  }

  void SetConstant(std::string_view name, simdjson::ondemand::value value,
                   const EsFieldValue& read, Known& known, Added& added,
                   Added& constants) const {
    WriteEsField(known.value, 0, value, read, _index, name, nullptr);
    auto& constant = known.options->rule->constant;
    constant =
      duckdb::FlatVector::GetData<duckdb::string_t>(known.value)[0].AsView();
    if (constant.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
        ERR_MSG("failed to parse field [", name, "] for index [", _index,
                "]: an empty value of a [constant_keyword] is not supported "
                "yet"));
    }
    EsFieldMapping field{.type = "constant_keyword",
                         .parameters = {{"value", constant}}};
    if (const auto it = added.find(name); it != added.end()) {
      it->second.parameters.insert(field.parameters.extract("value"));
    } else {
      constants.emplace(name, std::move(field));
    }
  }

  EsFieldMapping InferField(std::string_view name,
                            simdjson::ondemand::value value,
                            const EsFieldValue& read) const {
    if (read.type == JsonType::array || read.type == JsonType::object) {
      auto field =
        _templates ? _templates->Find(name, {.name = kObject}) : std::nullopt;
      return field ? *std::move(field)
                   : EsFieldMapping{.type = std::string{kEsDisabledType}};
    }
    const auto format = read.type == JsonType::string && _detects_dates
                          ? DetectEsDate(read.text)
                          : std::nullopt;
    const std::string_view matched =
      read.type == JsonType::boolean        ? "boolean"
      : read.type == JsonType::string       ? (format ? "date" : "string")
      : IsJsonFloat(value.raw_json_token()) ? "double"
                                            : "long";
    const auto& type = *absl::c_find_if(
      kMatchTypes, [&](const auto& entry) { return entry.name == matched; });
    if (_templates) {
      if (auto field = _templates->Find(name, type)) {
        if (format && !format->empty() && field->type == "date") {
          field->parameters.try_emplace("format", *format);
        }
        return *std::move(field);
      }
    }
    EsFieldMapping field{.type = std::string{type.mapped}};
    if (format && !format->empty()) {
      field.parameters.emplace("format", *format);
    }
    if (field.type == "text") {
      field.fields.emplace(
        "keyword", EsFieldMapping{.type = "keyword",
                                  .parameters = {{"ignore_above", "256"}}});
    }
    return field;
  }

  [[noreturn]] void ThrowMalformed() const {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("failed to parse document for index [", _index,
                            "]: it must be a JSON object"));
  }

  std::string_view _index;
  utils::JsonParser _json;
  irs::containers::NodeHashMap<std::string, Known> _known;
  irs::containers::FlatHashSet<std::string> _disabled;
  irs::containers::FlatHashSet<std::string> _seen;
  EsTypeMapping _mapping;
  std::optional<DynamicTemplates> _templates;
  irs::containers::FlatHashMap<std::string, std::string> _aliases;
  EsDynamic _dynamic = EsDynamic::True;
  const catalog::Tags* _settings = nullptr;
  bool _detects_dates = true;
  size_t _count = 0;
};

void EsKeywordFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                       duckdb::Vector& result) {
  duckdb::StringVector::AddHeapReference(result, args.data[0]);
  duckdb::BinaryExecutor::Execute<duckdb::string_t, int64_t, duckdb::string_t>(
    args.data[0], args.data[1], result, args.size(),
    [](duckdb::string_t text,
       int64_t limit) -> std::optional<duckdb::string_t> {
      if (std::cmp_greater(text.GetSize(), limit) &&
          std::cmp_greater(
            simdutf::utf16_length_from_utf8(text.GetData(), text.GetSize()),
            limit)) {
        return std::nullopt;
      }
      return text;
    });
}

void EsTextFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  result.Reference(args.data[0]);
}

void EsBooleanFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                       duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<bool, duckdb::string_t>(
    args.data[0], result, args.size(), [](bool value) {
      return duckdb::string_t{std::string_view{value ? "true" : "false"}};
    });
}

absl::Mutex& MappingLock(duckdb::ClientContext& context,
                         std::string_view index) {
  static std::array<absl::Mutex, 64> locks;
  return locks[absl::HashOf(context.Session().Place(), index) % locks.size()];
}

bool LacksConstant(const catalog::TableDefinition& table) {
  return absl::c_any_of(table.columns, [](const auto& column) {
    return EsTag(column, kEsTypeTag) == "constant_keyword" &&
           EsTag(column, absl::StrCat(kEsParameterTag, "value")).empty();
  });
}

std::vector<std::string> MappedIndices(const catalog::Lookup& lookup,
                                       std::string_view expression,
                                       const EsIndicesOptions& options,
                                       bool write_index_only) {
  std::vector<std::string> indices;
  if (write_index_only) {
    if (expression == "_all" || absl::StrContains(expression, '*')) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("The index expression [", expression, "] and options provided ",
                "did not point to a single write-index"));
    }
    for (const std::string_view name :
         absl::StrSplit(expression, ',', absl::SkipEmpty())) {
      indices.push_back(ResolveEsWriteIndex(lookup, name, false));
    }
    absl::c_sort(indices);
    indices.erase(std::ranges::unique(indices).begin(), indices.end());
  } else {
    for (const auto& index : ResolveEsIndices(lookup, expression, options)) {
      indices.push_back(index.table.object->header.name);
    }
  }
  if (indices.empty()) {
    ThrowNoSuchIndex(expression);
  }
  return indices;
}

}  // namespace

void RegisterEsKeyword(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(duckdb::ScalarFunction{
    duckdb::Identifier{kEsKeywordFunction},
    {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BIGINT},
    duckdb::LogicalType::VARCHAR,
    EsKeywordFunction});
  loader.AddFunction(duckdb::ScalarFunction{
    duckdb::Identifier{kEsTextFunction},
    {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR},
    duckdb::LogicalType::VARCHAR,
    EsTextFunction});
  loader.AddFunction(
    duckdb::ScalarFunction{duckdb::Identifier{kEsBooleanFunction},
                           {duckdb::LogicalType::BOOLEAN},
                           duckdb::LogicalType::VARCHAR,
                           EsBooleanFunction});
  auto lower = duckdb::LowerFun::GetFunction();
  lower.SetName("sdb_es_lower");
  loader.AddFunction(std::move(lower));
}

std::string_view EsParameterValue(std::string_view parameter,
                                  std::string_view type,
                                  std::string_view value) {
  if (!value.empty()) {
    return value;
  }
  const auto named = [&](const FieldParameter& entry) {
    return entry.name == parameter;
  };
  const auto it = absl::c_find_if(kTypeDefaults, [&](const TypeDefault& entry) {
    return entry.type == type && entry.parameter == parameter;
  });
  return it != kTypeDefaults.end()
           ? it->value
           : absl::c_find_if(kKeptParameters, named)->types;
}

std::vector<std::string> EsCopyTargets(std::string_view copy_to) {
  std::vector<std::string> targets;
  if (copy_to.empty()) {
    return targets;
  }
  utils::JsonParser json;
  if (const auto ec = json.Parse(copy_to); ec != simdjson::SUCCESS) {
    RefuseEsMapping(simdjson::error_message(ec));
  }
  for (const std::string_view target : json.Document().get_array()) {
    targets.emplace_back(target);
  }
  return targets;
}

std::string_view EsFieldMapping::Get(std::string_view parameter) const {
  const auto it = parameters.find(parameter);
  return it == parameters.end() ? std::string_view{} : it->second;
}

void AppendEsParameter(utils::JsonBuilder& sb, std::string_view name,
                       std::string_view value) {
  sb.Comma();
  sb.AppendQuoted(name);
  sb.AppendRaw(":");
  if (absl::c_linear_search(kTextParameters, name) && !value.starts_with('{')) {
    sb.AppendQuoted(value);
  } else {
    sb.AppendRaw(value);
  }
}

std::string EsFieldJson(const EsFieldMapping& field) {
  utils::JsonBuilder sb;
  sb.AppendRaw(R"({"type":")");
  sb.AppendRaw(field.type);
  sb.AppendRaw("\"");
  for (const auto& [name, value] : field.parameters) {
    AppendEsParameter(sb, name, value);
  }
  sb.AppendRaw("}");
  return std::string{sb.View()};
}

EsFieldMapping EsColumnMapping(const catalog::Column& column,
                               std::string_view type) {
  EsFieldMapping field{.type = std::string{type}};
  for (const auto& [tag, value] : column.tags) {
    std::string_view parameter = tag;
    if (tag != kEsTypeTag && !tag.starts_with(kEsFieldsTag) &&
        absl::ConsumePrefix(&parameter, kEsParameterTag)) {
      field.parameters.emplace(parameter, value);
    }
  }
  return field;
}

EsFieldMapping ParseEsField(std::string_view name, std::string_view json) {
  utils::JsonParser parser;
  if (const auto ec = parser.Parse(json); ec != simdjson::SUCCESS) {
    RefuseEsMapping(simdjson::error_message(ec));
  }
  return ParseField(name, parser.Document().get_value(), {});
}

void RefuseEsMapping(std::string_view reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("Failed to parse mapping: ", reason));
}

irs::containers::FlatHashSet<std::string> EsDisabledFields(
  const catalog::TableDefinition& table) {
  irs::containers::FlatHashSet<std::string> fields;
  for (const auto& [tag, name] : table.tags) {
    if (absl::StartsWith(tag, kEsDisabledTag)) {
      fields.emplace(name);
    }
  }
  return fields;
}

irs::containers::FlatHashMap<std::string, std::string> EsFieldAliases(
  const catalog::TableDefinition& table) {
  irs::containers::FlatHashMap<std::string, std::string> aliases;
  for (const auto& [tag, value] : table.tags) {
    if (absl::StartsWith(tag, kEsFieldAliasTag)) {
      const auto name = EsTopName(value);
      aliases.emplace(name, value.substr(name.size() + 1));
    }
  }
  return aliases;
}

void ThrowEsAliasWrite(std::string_view field) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("Cannot write to a field alias [", field, "]."));
}

EsDynamic EsDynamicOf(const catalog::TableDefinition& table) {
  const auto tag = table.tags.find(kEsDynamicTag);
  if (tag == table.tags.end() || tag->second == "false") {
    return EsDynamic::False;
  }
  return tag->second == "strict" ? EsDynamic::Strict : EsDynamic::True;
}

std::string_view EsTag(const catalog::Column& column, std::string_view name) {
  const auto tag = column.tags.find(name);
  return tag == column.tags.end() ? std::string_view{} : tag->second;
}

std::string_view EsColumnType(const catalog::Column& column) {
  const auto type = EsTag(column, kEsTypeTag);
  if (!type.empty()) {
    return type;
  }
  const auto it = absl::c_find_if(kEsTypes, [&](const TypeEntry& entry) {
    return !entry.tagged && entry.column == column.type.id();
  });
  return it == kEsTypes.end() ? std::string_view{} : it->name;
}

void ValidateEsFieldName(std::string_view index, std::string_view name) {
  // Elasticsearch's metadata fields, and the names its sort gives a meaning.
  static constexpr std::array<std::string_view, 18> kReserved{
    "_data_stream_timestamp",
    "_doc",
    "_doc_count",
    "_feature",
    "_field_names",
    "_id",
    "_ignored",
    "_ignored_source",
    "_index",
    "_inference_fields",
    "_nested_path",
    "_primary_term",
    "_routing",
    "_score",
    "_seq_no",
    "_source",
    "_tier",
    "_version",
  };
  if (absl::StripAsciiWhitespace(name).empty() ||
      absl::StrContains(name, '.') || absl::c_binary_search(kReserved, name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("Failed to parse mapping: invalid field name [",
                            name, "] for index [", index, "]"));
  }
}

duckdb::LogicalType EsTypeToLogical(const EsFieldMapping& field) {
  return field.type == "ip"          ? irs::pg::INET()
         : field.type == "geo_point" ? EsPointType()
         : field.type == kEsVectorType
           ? EsVectorColumn(field)
           : duckdb::LogicalType{FindType(field.type)->column};
}

bool IsEsTypeTagged(std::string_view es_type) {
  return FindType(es_type)->tagged;
}

std::optional<EsFieldRule> EsFieldRuleOf(
  std::string_view es_type,
  absl::FunctionRef<std::string_view(std::string_view)> parameter) {
  using enum EsFieldRule::Kind;
  if (es_type == "date") {
    const auto format = parameter("format");
    return format.empty() ? std::nullopt
                          : std::optional<EsFieldRule>{
                              {.kind = Date, .format = EsDateFormat{format}}};
  }
  if (es_type == "date_nanos") {
    return EsFieldRule{.kind = Date,
                       .format = EsDateFormat{EsParameterValue(
                         "format", es_type, parameter("format"))}};
  }
  if (es_type == "binary") {
    return EsFieldRule{.kind = Binary};
  }
  if (es_type == "geo_point") {
    return EsFieldRule{.kind = GeoPoint};
  }
  if (es_type == kEsVectorType) {
    return EsFieldRule{.kind = Vector,
                       .similarity = std::string{parameter("similarity")}};
  }
  if (es_type == "half_float") {
    return EsFieldRule{.kind = HalfFloat};
  }
  if (es_type == "scaled_float") {
    EsFieldRule rule{.kind = ScaledFloat};
    const bool parsed =
      absl::SimpleAtod(parameter("scaling_factor"), &rule.factor);
    SDB_ENSURE(parsed, "a mapping keeps a parsed factor");
    return rule;
  }
  if (es_type == "constant_keyword") {
    return EsFieldRule{.kind = Constant,
                       .constant = std::string{parameter("value")}};
  }
  return std::nullopt;
}

EsTypeMapping ParseEsMapping(simdjson::ondemand::object mapping) {
  EsTypeMapping out;
  for (auto section : mapping) {
    const std::string key{std::string_view{section.unescaped_key()}};
    simdjson::ondemand::value value = section.value();
    if (key == "dynamic") {
      out.dynamic = ParseDynamic(value);
    } else if (key == "properties") {
      if (IsEmptyArray(value)) {
        continue;
      }
      for (auto property : value.get_object()) {
        const std::string name{std::string_view{property.unescaped_key()}};
        out.properties.insert_or_assign(name,
                                        ParseField(name, property.value(), {}));
      }
    } else {
      ParseRootParameter(key, value, out);
    }
  }
  return out;
}

void CheckEsTemplates(const EsTypeMapping& mapping,
                      const EsAnalyzers& analyzers,
                      const EsSimilarities& similarities) {
  if (const auto it = mapping.tags.find(kEsTemplatesTag);
      it != mapping.tags.end()) {
    DynamicTemplates{it->second}.Check(analyzers, similarities);
  }
}

bool HasEsValue(simdjson::ondemand::value value) {
  switch (value.type().value()) {
    case JsonType::null:
      return false;
    case JsonType::array: {
      bool found = false;
      simdjson::ondemand::array array = value.get_array();
      for (auto element : array) {
        found |= HasEsValue(element.value());
      }
      const bool rewound = array.reset().error() == simdjson::SUCCESS;
      SDB_ENSURE(rewound, "a parsed array is read again");
      return found;
    }
    default:
      return true;
  }
}

void MapEsFields(duckdb::ClientContext& context, const catalog::RunScope* scope,
                 std::string_view index, std::span<const EsUnmappedDoc> docs,
                 bool create) {
  const auto lookup = catalog::RunLookup(context, scope);
  const auto found = FindEsTable(lookup, index, catalog::AclMode::NoRights);
  const auto* table =
    found ? &found->object->As<catalog::TableDefinition>() : nullptr;
  if (table ? EsDynamicOf(*table) != EsDynamic::True && !LacksConstant(*table)
            : !create || FindEsAlias(lookup, index)) {
    return;
  }
  bool wanted = docs.empty();
  FieldDiscovery fields{index, table};
  for (const auto& doc : docs) {
    if (doc.update && table) {
      continue;
    }
    try {
      const auto source =
        doc.update ? EsUpsertSource(index, doc.source, doc.limit) : doc.source;
      wanted = true;
      if (!source.empty()) {
        fields.Read(source, doc.limit);
      }
    } catch (const irs::SqlException& error) {
      wanted |= !doc.update;
      doc.item->error = std::make_shared<duckdb::ErrorData>(error);
    }
  }
  const auto& mapping = fields.Mapping();
  if (!table) {
    if (!wanted) {
      ThrowNoSuchIndex(index);
    }
    CreateEsIndex(context, scope, index, mapping);
  } else if (!mapping.properties.empty()) {
    AddEsFields(context, scope, index, mapping);
  }
}

namespace {

void ChangeEsIndices(
  duckdb::ClientContext& context, std::string_view expression,
  const EsIndicesOptions& options, bool write_index_only,
  absl::FunctionRef<void(const catalog::RunScope*, std::string_view)> change) {
  constexpr int kAttempts = 64;
  for (int attempt = 1;; ++attempt) {
    std::vector<std::string> indices;
    context.RunFunctionInTransaction([&] {
      indices = MappedIndices(catalog::SessionLookup(context), expression,
                              options, write_index_only);
    });
    try {
      ChangeEsMapping(context, indices, [&](const catalog::RunScope* scope) {
        for (const auto& index : indices) {
          change(scope, index);
        }
      });
      return;
    } catch (const std::exception& error) {
      const auto code = irs::pg::ToSqlError(duckdb::ErrorData{error}).errcode;
      if (attempt == kAttempts ||
          (!IsEsMappingRace(code) && code != ERRCODE_UNDEFINED_TABLE) ||
          !absl::c_all_of(indices, [&](const auto& index) {
            return AwaitEsConflict(context, index);
          })) {
        throw;
      }
      AwaitEsCommits();
    }
  }
}

}  // namespace

void PutEsMapping(duckdb::ClientContext& context, std::string_view expression,
                  const EsIndicesOptions& options, bool write_index_only,
                  std::string_view body) {
  const auto mapping = [&] {
    try {
      utils::JsonParser json;
      if (const auto ec = json.Parse(body); ec != simdjson::SUCCESS) {
        RefuseEsMapping(simdjson::error_message(ec));
      }
      return ParseEsMapping(json.Document().get_object());
    } catch (const simdjson::simdjson_error& error) {
      RefuseEsMapping(error.what());
    }
  }();
  ChangeEsIndices(context, expression, options, write_index_only,
                  [&](const catalog::RunScope* scope, std::string_view index) {
                    AddEsFields(context, scope, index, mapping);
                  });
}

void PutEsSettings(duckdb::ClientContext& context, std::string_view expression,
                   const EsIndicesOptions& options, bool preserve,
                   std::string_view body) {
  ChangeEsIndices(context, expression, options, false,
                  [&](const catalog::RunScope* scope, std::string_view index) {
                    SetEsSettings(context, scope, index, body, preserve);
                  });
}

void ChangeEsMapping(duckdb::ClientContext& context,
                     std::span<const std::string> indices,
                     absl::FunctionRef<void(const catalog::RunScope*)> change) {
  const duckdb::TaskScheduler::BlockingScope blocking;
  absl::InlinedVector<absl::Mutex*, 1> locks;
  for (const auto& index : indices) {
    locks.push_back(&MappingLock(context, index));
  }
  absl::c_sort(locks);
  locks.erase(std::ranges::unique(locks).begin(), locks.end());
  std::deque<absl::MutexLock> guards;
  for (auto* lock : locks) {
    guards.emplace_back(lock);
  }
  context.RunFunctionInTransaction([&] { change(nullptr); });
}

void AwaitEsMapping(duckdb::ClientContext& context, std::string_view index) {
  auto& lock = MappingLock(context, index);
  if (!lock.ReaderTryLock()) {
    const duckdb::TaskScheduler::BlockingScope blocking;
    lock.ReaderLock();
  }
  lock.ReaderUnlock();
}

void AwaitEsCommits() {
  const duckdb::TaskScheduler::BlockingScope blocking;
  auto& transactions = catalog::Transactions::Get();
  transactions.AwaitPublished(transactions.LastPlaced());
}

bool AwaitEsConflict(duckdb::ClientContext& context, std::string_view index) {
  constexpr auto kTimeout = absl::Seconds(10);
  std::shared_ptr<catalog::Running> running;
  if (!index.empty()) {
    context.RunFunctionInTransaction([&] {
      if (const auto table = FindEsTable(catalog::SessionLookup(context), index,
                                         catalog::AclMode::NoRights)) {
        running = table->object->running;
      }
    });
  }
  const duckdb::TaskScheduler::BlockingScope blocking;
  if (running &&
      !irs::utils::downCast<search::Store>(*running).AwaitClaim(kTimeout)) {
    return false;
  }
  AwaitEsCommits();
  return true;
}

bool IsEsMappingRace(int errcode) noexcept {
  switch (errcode) {
    case ERRCODE_DUPLICATE_SCHEMA:
    case ERRCODE_DUPLICATE_TABLE:
    case ERRCODE_DUPLICATE_COLUMN:
    case ERRCODE_DUPLICATE_OBJECT:
    case ERRCODE_OBJECT_IN_USE:
    case ERRCODE_T_R_SERIALIZATION_FAILURE:
      return true;
    default:
      return false;
  }
}

}  // namespace sdb::connector
