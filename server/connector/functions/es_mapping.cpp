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

#include "connector/functions/es_mapping.h"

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
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector_operations/binary_executor.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/inet/inet_type.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

#include "catalog/entry/search_table.h"
#include "catalog/transaction.h"
#include "connector/functions/es_analyzer.h"
#include "connector/functions/es_common.h"
#include "connector/functions/es_doc.h"
#include "connector/functions/es_geo.h"
#include "connector/functions/es_number.h"
#include "connector/functions/es_similarity.h"
#include "connector/functions/es_vector.h"
#include "pg/connection_context.h"
#include "server/utils/simdjson_sink.h"
#include "utils/json_builder.h"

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
  {"coerce", "true"},
  {"copy_to", "[]"},
  {"element_type", "float"},
  {"ignore_z_value", "true"},
  {"null_value", "null"},
  {"script", ""},
  {"split_queries_on_whitespace", "false"},
  {"time_series_dimension", "false"},
});

// The parameters that a mapping keeps and shows, with their default.
constexpr auto kKeptParameters = std::to_array<FieldParameter>({
  {"analyzer", "default"},
  {"dims", ""},
  {"doc_values", "true"},
  {"format", kEsDateFormat},
  {"ignore_above", kEsNoIgnoreAbove},
  {"index", "true"},
  {"index_options", "docs"},
  {"meta", ""},
  {"normalizer", "null"},
  {"norms", "false"},
  {"scaling_factor", ""},
  {"search_analyzer", "default"},
  {"search_quote_analyzer", "default"},
  {"similarity", "null"},
  {"store", "false"},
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
  "value",
});

constexpr auto kNullParameters =
  std::to_array<std::string_view>({"normalizer", "similarity"});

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

std::string ParseIndexOptions(std::string_view type, std::string_view token) {
  const std::vector<std::string_view> accepted =
    type == "text"
      ? std::vector<std::string_view>{"positions", "docs", "freqs", "offsets"}
      : std::vector<std::string_view>{"docs", "freqs"};
  if (!absl::c_linear_search(accepted, token)) {
    RefuseEsMapping(
      absl::StrCat("Unknown value [", token,
                   "] for field [index_options] - accepted values are [",
                   absl::StrJoin(accepted, ", "), "]"));
  }
  return std::string{token};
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
    if (absl::c_any_of(out.fields, [&](const auto& other) {
          return other.first != sub_name &&
                 absl::EqualsIgnoreCase(other.first, sub_name);
        })) {
      RefuseEsMapping(absl::StrCat("field [", path,
                                   "] is not supported yet: another subfield "
                                   "differs only in case"));
    }
    auto field = ParseField(path, sub.value(), {}, sub_name);
    if (field.type != "keyword" && field.type != "wildcard") {
      RefuseEsMapping(absl::StrCat("type [", field.type, "] on field [", path,
                                   "] is not supported yet: a subfield can "
                                   "only be a [keyword] or a [wildcard]"));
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
    if (kept == kKeptParameters.end()) {
      continue;
    }
    auto normalized =
      key == "ignore_above" ? ParseIgnoreAbove(name, Unquoted(token))
      : key == "meta" || key == "format" || key == "value" || key == "dims" ||
          (key == "index_options" && field.type == kEsVectorType)
        ? token
      : key == "scaling_factor" ? ParseScalingFactor(Unquoted(token))
      : key == "index_options"  ? ParseIndexOptions(field.type, Unquoted(token))
      : absl::c_linear_search(kTextParameters, key)
        ? std::string{Unquoted(token)}
        : ParseBoolean(Unquoted(token));
    if (normalized == EsParameterValue(key, field.type, {}) &&
        !key.starts_with("search_")) {
      continue;
    }
    if (key == "format") {
      CheckFormat(name, normalized);
    }
    field.parameters.emplace(key, std::move(normalized));
  }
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

bool IsJsonFloat(std::string_view token) {
  return token.find_first_of(".eE") != std::string_view::npos;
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
  FieldDiscovery(std::string_view index,
                 duckdb::optional_ptr<duckdb::TableCatalogEntry> table)
    : _index{index} {
    if (!table) {
      return;
    }
    for (const auto& column : table->GetColumns().Logical()) {
      const auto name = column.Name().GetIdentifierName();
      if (name != kEsIdColumn && name != kEsSourceColumn) {
        _known.try_emplace(
          name, column.Type(),
          EsFieldRuleOf(EsColumnType(column), [&](std::string_view parameter) {
            return EsTag(column, absl::StrCat(kEsParameterTag, parameter));
          }));
        _count += 1 + absl::c_count_if(column.Tags(), [](const auto& tag) {
                    return absl::StartsWith(tag.first, kEsFieldsTag);
                  });
      }
    }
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
    std::map<std::string, EsFieldMapping, std::less<>> added;
    std::map<std::string, EsFieldMapping, std::less<>> constants;
    absl::Cleanup forget = [&] {
      for (const auto& [name, field] : constants) {
        _known.at(name).rule->constant.clear();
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
      const auto top = EsTopName(name);
      if (_disabled.contains(top)) {
        continue;
      }
      if (_aliases.contains(top)) {
        ThrowEsAliasWrite(top);
      }
      auto known = _known.find(name);
      const bool unmapped = known == _known.end();
      if (unmapped && !HasEsValue(value)) {
        continue;
      }
      if (unmapped && _dynamic != EsDynamic::True) {
        if (_dynamic == EsDynamic::Strict) {
          RefuseEsStrict(top);
        }
        continue;
      }
      const auto read = ReadEsField(value, _index, name);
      if (unmapped) {
        for (const std::string_view part : absl::StrSplit(name, '.')) {
          ValidateEsFieldName(_index, part);
        }
        if (top.size() != name.size() && _known.contains(top)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
            ERR_MSG("failed to parse field [", top, "] for index [", _index,
                    "]: [", name, "] makes it an object"));
        }
        auto field = top.size() == name.size()
                       ? InferField(name, value, read)
                       : EsFieldMapping{.type = std::string{kEsDisabledType}};
        if (field.type == kEsDisabledType) {
          _disabled.emplace(top);
          added.try_emplace(std::string{top}, std::move(field));
          continue;
        }
        known = _known
                  .try_emplace(name, EsTypeToLogical(field),
                               EsFieldRuleOf(field.type,
                                             [&](std::string_view parameter) {
                                               return field.Get(parameter);
                                             }))
                  .first;
        added.try_emplace(std::string{name}, std::move(field));
      }
      if (auto& rule = known->second.rule;
          rule && rule->kind == EsFieldRule::Kind::Constant) {
        if (rule->constant.empty()) {
          auto& vector = known->second.value;
          WriteEsField(vector, 0, value, read, _index, name, nullptr);
          rule->constant =
            duckdb::FlatVector::GetData<duckdb::string_t>(vector)[0].AsView();
          if (rule->constant.empty()) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
              ERR_MSG("failed to parse field [", name, "] for index [", _index,
                      "]: an empty value of a [constant_keyword] is not "
                      "supported yet"));
          }
          EsFieldMapping field{.type = "constant_keyword",
                               .parameters = {{"value", rule->constant}}};
          if (const auto it = added.find(name); it != added.end()) {
            it->second.parameters.insert(field.parameters.extract("value"));
          } else {
            constants.emplace(name, std::move(field));
          }
          continue;
        }
        WriteEsField(known->second.value, 0, value, read, _index, name, &*rule);
        continue;
      }
      if (known->second.value.GetType().id() !=
            duckdb::LogicalTypeId::VARCHAR ||
          read.type == JsonType::array || read.type == JsonType::object) {
        WriteEsField(known->second.value, 0, value, read, _index, name,
                     known->second.rule ? &*known->second.rule : nullptr);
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
    Known(const duckdb::LogicalType& type, std::optional<EsFieldRule> rule)
      : value{type, 1}, rule{std::move(rule)} {}

    duckdb::Vector value;
    std::optional<EsFieldRule> rule;
  };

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

absl::Mutex& MappingLock(duckdb::ClientContext& context,
                         std::string_view index) {
  static std::array<absl::Mutex, 64> locks;
  const auto database = duckdb::DatabaseManager::GetDefaultDatabase(context);
  return locks[absl::HashOf(database.GetIdentifierName(), index) %
               locks.size()];
}

bool LacksConstant(const duckdb::TableCatalogEntry& table) {
  return absl::c_any_of(table.GetColumns().Logical(), [](const auto& column) {
    return EsTag(column, kEsTypeTag) == "constant_keyword" &&
           EsTag(column, absl::StrCat(kEsParameterTag, "value")).empty();
  });
}

std::vector<std::string> MappedIndices(duckdb::CatalogEntryRetriever& retriever,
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
      indices.push_back(ResolveEsWriteIndex(retriever, name, false));
    }
    absl::c_sort(indices);
    indices.erase(std::ranges::unique(indices).begin(), indices.end());
  } else {
    for (const auto& index : ResolveEsIndices(retriever, expression, options)) {
      indices.push_back(index.table.name.GetIdentifierName());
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
  const duckdb::TableCatalogEntry& table) {
  irs::containers::FlatHashSet<std::string> fields;
  for (const auto& [tag, name] : table.tags) {
    if (absl::StartsWith(tag, kEsDisabledTag)) {
      fields.emplace(name);
    }
  }
  return fields;
}

irs::containers::FlatHashMap<std::string, std::string> EsFieldAliases(
  const duckdb::TableCatalogEntry& table) {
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

EsDynamic EsDynamicOf(const duckdb::TableCatalogEntry& table) {
  const auto tag = table.tags.find(kEsDynamicTag);
  if (tag == table.tags.end() || tag->second == "false") {
    return EsDynamic::False;
  }
  return tag->second == "strict" ? EsDynamic::Strict : EsDynamic::True;
}

std::string_view EsTag(const duckdb::ColumnDefinition& column,
                       std::string_view name) {
  const auto tag = column.Tags().find(name);
  return tag == column.Tags().end() ? std::string_view{} : tag->second;
}

std::string_view EsColumnType(const duckdb::ColumnDefinition& column) {
  const auto type = EsTag(column, kEsTypeTag);
  if (!type.empty()) {
    return type;
  }
  const auto it = absl::c_find_if(kEsTypes, [&](const TypeEntry& entry) {
    return !entry.tagged && entry.column == column.Type().id();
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
  return field.type == "ip"          ? duckdb::make_inet_type()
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

void MapEsFields(duckdb::ClientContext& context, const duckdb::RoleAccess& role,
                 std::string_view index, std::span<const EsUnmappedDoc> docs,
                 bool create) {
  duckdb::CatalogEntryRetriever retriever{context, role};
  const auto table = FindEsTable(duckdb::AclMode::NoRights, retriever, index);
  if (table ? EsDynamicOf(*table) != EsDynamic::True && !LacksConstant(*table)
            : !create || FindEsAlias(retriever, index)) {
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
    CreateEsIndex(context, role, index, mapping);
  } else if (!mapping.properties.empty()) {
    AddEsFields(context, role, index, mapping);
  }
}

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
  constexpr int kAttempts = 64;
  for (int attempt = 1;; ++attempt) {
    std::vector<std::string> indices;
    context.RunFunctionInTransaction([&] {
      duckdb::CatalogEntryRetriever retriever{context, duckdb::Role(context)};
      indices = MappedIndices(retriever, expression, options, write_index_only);
    });
    try {
      ChangeEsMapping(context, indices, [&](const duckdb::RoleAccess& role) {
        for (const auto& index : indices) {
          AddEsFields(context, role, index, mapping);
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

void ChangeEsMapping(
  duckdb::ClientContext& context, std::span<const std::string> indices,
  absl::FunctionRef<void(const duckdb::RoleAccess&)> change) {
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
  context.RunFunctionInTransaction([&] { change(duckdb::Role(context)); });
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
  catalog::Transactions::Get().AwaitApplied();
}

bool AwaitEsConflict(duckdb::ClientContext& context, std::string_view index) {
  constexpr auto kTimeout = absl::Seconds(10);
  if (const auto winner = ConnectionContext::Get(context).TakeLostTo()) {
    std::shared_ptr<duckdb::AttachedDatabase> database;
    context.RunFunctionInTransaction([&] {
      database =
        duckdb::Catalog::GetCatalog(
          context, duckdb::DatabaseManager::GetDefaultDatabase(context))
          .GetAttached()
          .shared_from_this();
    });
    const duckdb::TaskScheduler::BlockingScope blocking;
    if (winner >= duckdb::TRANSACTION_ID_START) {
      return database->GetTransactionManager()
        .Cast<catalog::TransactionManager>()
        .AwaitEnd(winner, kTimeout);
    }
    catalog::Transactions::Get().AwaitPublished(winner);
    return true;
  }
  std::shared_ptr<search::Store> store;
  if (!index.empty()) {
    context.RunFunctionInTransaction([&] {
      duckdb::CatalogEntryRetriever retriever{context, duckdb::Role(context)};
      if (const auto table =
            FindEsTable(duckdb::AclMode::NoRights, retriever, index)) {
        store = table->Cast<catalog::SearchTableEntry>().Storage();
      }
    });
  }
  if (!store) {
    AwaitEsCommits();
    return true;
  }
  if (store->ExclusiveClaim() != search::Store::Exclusive::Drop) {
    return true;
  }
  const duckdb::TaskScheduler::BlockingScope blocking;
  return store->AwaitDrop(kTimeout);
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
