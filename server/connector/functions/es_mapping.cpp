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
#include <absl/hash/hash.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/synchronization/mutex.h>
#include <simdutf.h>

#include <array>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector_operations/binary_executor.hpp>
#include <iresearch/function/scalar_function.hpp>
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

#include "connector/functions/es_common.h"
#include "connector/functions/es_doc.h"
#include "server/utils/simdjson_sink.h"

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

std::string ParseIgnoreAbove(std::string_view field,
                             simdjson::ondemand::value value) {
  constexpr int64_t kNoLimit = std::numeric_limits<int32_t>::max();
  int64_t limit = -1;
  if ((value.type() == JsonType::string ? value.get_int64_in_string()
                                        : value.get_int64())
          .get(limit) != simdjson::SUCCESS ||
      limit < 0 || limit > kNoLimit) {
    RefuseEsMapping(absl::StrCat("[ignore_above] of field [", field,
                                 "] must be a non-negative 32-bit integer"));
  }
  return limit == kNoLimit ? std::string{} : absl::StrCat(limit);
}

bool IsDefault(std::string_view key, simdjson::ondemand::value value) {
  bool set = false;
  return (key == "index" || key == "doc_values" || key == "store") &&
         value.get_bool().get(set) == simdjson::SUCCESS &&
         set == (key != "store");
}

std::string ParseKeyword(std::string_view field,
                         simdjson::ondemand::object mapping) {
  std::string limit;
  std::string type;
  for (auto param : mapping) {
    const std::string_view key = param.unescaped_key();
    simdjson::ondemand::value value = param.value();
    if (key == "type") {
      type = std::string_view{value.get_string()};
    } else if (key == "ignore_above") {
      limit = ParseIgnoreAbove(field, value);
    } else if (!IsDefault(key, value)) {
      RefuseEsMapping(absl::StrCat("[", key, "] on field [", field,
                                   "] is not supported yet"));
    }
  }
  if (type.empty()) {
    RefuseEsMapping(absl::StrCat("No type specified for field [", field, "]"));
  }
  if (type != "keyword") {
    RefuseEsMapping(absl::StrCat("type [", type, "] on field [", field,
                                 "] is not supported yet: a subfield can only "
                                 "be a [keyword]"));
  }
  return limit;
}

struct FieldParameter {
  std::string_view name;
  std::string_view types;
};

// The parameters Elasticsearch knows, with the initials of the types that have
// them: Keyword, Text, Long and integer, Float and double, Boolean, Date.
constexpr auto kFieldParameters = std::to_array<FieldParameter>({
  {"analyzer", "T"},
  {"coerce", "LF"},
  {"copy_to", "KTLFBD"},
  {"doc_values", "KTLFBD"},
  {"eager_global_ordinals", "KT"},
  {"fielddata", "T"},
  {"fielddata_frequency_filter", "T"},
  {"fields", "KTLFBD"},
  {"format", "D"},
  {"ignore_above", "K"},
  {"ignore_malformed", "LFBD"},
  {"index", "KTLFBD"},
  {"index_options", "KT"},
  {"index_phrases", "T"},
  {"index_prefixes", "T"},
  {"locale", "D"},
  {"meta", "KTLFBD"},
  {"norms", "KT"},
  {"normalizer", "K"},
  {"null_value", "KLFBD"},
  {"on_script_error", "KLFBD"},
  {"position_increment_gap", "T"},
  {"script", "KLFBD"},
  {"search_analyzer", "T"},
  {"search_quote_analyzer", "T"},
  {"similarity", "KT"},
  {"split_queries_on_whitespace", "K"},
  {"store", "KTLFBD"},
  {"synthetic_source_keep", "KTLFBD"},
  {"term_vector", "T"},
  {"time_series_dimension", "KLFB"},
  {"time_series_metric", "LF"},
});

// What the parameters that would change a result have to be.
constexpr auto kFixedParameters = std::to_array<FieldParameter>({
  {"coerce", "true"},
  {"copy_to", "[]"},
  {"normalizer", ""},
  {"null_value", "null"},
  {"script", ""},
  {"similarity", "BM25"},
  {"split_queries_on_whitespace", "false"},
  {"time_series_dimension", "false"},
});

char TypeInitial(std::string_view type) {
  return type == "integer" ? 'L'
         : type == "double"
           ? 'F'
           : absl::ascii_toupper(static_cast<unsigned char>(type.front()));
}

std::string_view Token(simdjson::ondemand::value& value) {
  return absl::StripAsciiWhitespace(std::string_view{value.raw_json()});
}

std::string_view Unquoted(std::string_view token) {
  return token.size() > 1 && token.front() == '"'
           ? token.substr(1, token.size() - 2)
           : token;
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
                          simdjson::ondemand::value value) {
  if (value.type() != JsonType::object) {
    RefuseEsMapping(
      absl::StrCat("Expected map for property [fields] on field [", name, "]"));
  }
  const auto refuse = [&](std::string_view parameter) {
    RefuseEsMapping(absl::StrCat("[", parameter, "] on field [", name,
                                 "] is not supported yet"));
  };
  EsFieldMapping field;
  std::string format;
  bool object = false;
  bool disabled = false;
  std::map<std::string, std::string, std::less<>> others;
  for (auto param : value.get_object()) {
    const std::string_view key = param.unescaped_key();
    if (key == "type") {
      field.type = std::string_view{param.value().get_string()};
    } else if (key == "format") {
      format = std::string_view{param.value().get_string()};
    } else if (key == "ignore_above") {
      field.ignore_above = ParseIgnoreAbove(name, param.value());
    } else if (key == "fields") {
      simdjson::ondemand::value fields = param.value();
      if (IsEmptyArray(fields)) {
        continue;
      }
      for (auto sub : fields.get_object()) {
        const std::string sub_name{std::string_view{sub.unescaped_key()}};
        const auto path = absl::StrCat(name, ".", sub_name);
        if (absl::StrContains(sub_name, '.')) {
          RefuseEsMapping(absl::StrCat("Field name [", sub_name,
                                       "] which is a multi field of [", name,
                                       "] cannot contain '.'"));
        }
        if (absl::c_any_of(field.fields, [&](const auto& other) {
              return other.first != sub_name &&
                     absl::EqualsIgnoreCase(other.first, sub_name);
            })) {
          RefuseEsMapping(absl::StrCat("field [", path,
                                       "] is not supported yet: another "
                                       "subfield differs only in case"));
        }
        field.fields.insert_or_assign(
          sub_name, ParseKeyword(path, sub.value().get_object()));
      }
    } else if (key == "enabled") {
      simdjson::ondemand::value enabled = param.value();
      disabled = std::string_view{absl::StripAsciiWhitespace(
                   enabled.raw_json_token())} == "false" ||
                 (enabled.type() == JsonType::string &&
                  std::string_view{enabled.get_string()} == "false");
      object = true;
    } else if (key == "properties") {
      object = true;
      disabled = false;
      break;
    } else {
      std::string other{key};
      simdjson::ondemand::value given = param.value();
      others.insert_or_assign(std::move(other), std::string{Token(given)});
    }
  }
  if (object && field.type.empty()) {
    field.type = kEsDisabledType;
  }
  if (field.type == kEsDisabledType && !disabled) {
    RefuseEsMapping(absl::StrCat("the object [", name,
                                 "] is not supported yet: an object can only "
                                 "have [enabled] set to false"));
  }
  if (field.type.empty()) {
    RefuseEsMapping(absl::StrCat("No type specified for field [", name, "]"));
  }
  if (field.type != kEsDisabledType) {
    EsTypeToLogical(name, field.type);
  }
  const auto check = [&](std::string_view key, std::string_view token) {
    const auto known = absl::c_find_if(
      kFieldParameters, [&](const auto& entry) { return entry.name == key; });
    if (field.type == kEsDisabledType || known == kFieldParameters.end() ||
        !absl::StrContains(known->types, TypeInitial(field.type))) {
      RefuseEsMapping(absl::StrCat("Mapping definition for [", name,
                                   "] has unsupported parameters:  [", key,
                                   " : ", Unquoted(token), "]"));
    }
    const auto fixed = absl::c_find_if(
      kFixedParameters, [&](const auto& entry) { return entry.name == key; });
    if (fixed != kFixedParameters.end() && fixed->types != Unquoted(token)) {
      refuse(key);
    }
  };
  for (const auto& [key, token] : others) {
    check(key, token);
    if (key == "meta") {
      field.meta = token;
    } else if (key == "analyzer") {
      field.analyzer = Unquoted(token);
    } else if (key.ends_with("analyzer")) {
      field.search_analyzers.emplace(key, Unquoted(token));
    }
  }
  if (!field.ignore_above.empty()) {
    check("ignore_above", field.ignore_above);
  }
  if (!format.empty()) {
    check("format", format);
    if (format != kEsDateFormat) {
      CheckFormat(name, format);
      field.format = format;
    }
  }
  if (object && field.type != kEsDisabledType) {
    check("enabled", disabled ? "false" : "true");
  }
  if (field.type != "keyword") {
    if (!field.fields.empty() && field.type != "text") {
      RefuseEsMapping(absl::StrCat(
        "field [", name, ".", field.fields.begin()->first,
        "] under a field of type [", field.type, "] is not supported yet"));
    }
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
    out.meta = token;
    return;
  }
  static constexpr auto kDefaults = std::to_array<Default>({
    {"date_detection", "true"},
    {"dynamic_date_formats", "[]"},
    {"dynamic_templates", "[]"},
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

EsFieldMapping InferField(simdjson::ondemand::value value,
                          const EsFieldValue& read) {
  switch (read.type) {
    case JsonType::boolean:
      return {.type = "boolean"};
    case JsonType::number:
      return {.type = IsJsonFloat(value.raw_json_token()) ? "float" : "long"};
    case JsonType::string:
      if (const auto format = DetectEsDate(read.text)) {
        return {.type = "date", .format = std::string{*format}};
      }
      return {.type = "text", .fields = {{"keyword", "256"}}};
    default:
      return {.type = std::string{kEsDisabledType}};
  }
}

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
        _known.try_emplace(name, column.Type(), EsTag(column, kEsFormatTag));
        _count += 1 + absl::c_count_if(column.Tags(), [](const auto& tag) {
                    return absl::StartsWith(tag.first, kEsFieldsTag);
                  });
      }
    }
    _disabled = EsDisabledFields(*table);
    _count += _disabled.size();
  }

  void Read(std::string_view source, const char* limit) {
    simdjson::ondemand::object object;
    if (_json.Parse(source, limit - source.data()) != simdjson::SUCCESS ||
        _json.Document().get_object().get(object) != simdjson::SUCCESS) {
      ThrowMalformed();
    }
    std::map<std::string, EsFieldMapping, std::less<>> added;
    absl::Cleanup forget = [&] {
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
      auto known = _known.find(name);
      const bool unmapped = known == _known.end();
      if (unmapped && !HasEsValue(value)) {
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
                       ? InferField(value, read)
                       : EsFieldMapping{.type = std::string{kEsDisabledType}};
        if (field.type == kEsDisabledType) {
          _disabled.emplace(top);
          added.try_emplace(std::string{top}, std::move(field));
          continue;
        }
        known =
          _known
            .try_emplace(name, EsTypeToLogical(name, field.type), field.format)
            .first;
        added.try_emplace(std::string{name}, std::move(field));
      }
      if (known->second.value.GetType().id() !=
            duckdb::LogicalTypeId::VARCHAR ||
          read.type == JsonType::array || read.type == JsonType::object) {
        WriteEsField(known->second.value, 0, value, read, _index, name,
                     known->second.format ? &*known->second.format : nullptr);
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
  }

  const EsTypeMapping& Mapping() const { return _mapping; }

 private:
  struct Known {
    Known(const duckdb::LogicalType& type, std::string_view date_format)
      : value{type, 1} {
      if (!date_format.empty()) {
        format.emplace(date_format);
      }
    }

    duckdb::Vector value;
    std::optional<EsDateFormat> format;
  };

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

}  // namespace

void RegisterEsKeyword(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(duckdb::ScalarFunction{
    "sdb_es_keyword",
    {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BIGINT},
    duckdb::LogicalType::VARCHAR,
    EsKeywordFunction});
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

duckdb::LogicalType EsTypeToLogical(std::string_view field,
                                    std::string_view es_type) {
  if (es_type == "keyword" || es_type == "text") {
    return duckdb::LogicalType::VARCHAR;
  }
  if (es_type == "long") {
    return duckdb::LogicalType::BIGINT;
  }
  if (es_type == "integer") {
    return duckdb::LogicalType::INTEGER;
  }
  if (es_type == "double") {
    return duckdb::LogicalType::DOUBLE;
  }
  if (es_type == "float") {
    return duckdb::LogicalType::FLOAT;
  }
  if (es_type == "boolean") {
    return duckdb::LogicalType::BOOLEAN;
  }
  if (es_type == "date") {
    return duckdb::LogicalType::TIMESTAMP;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("Failed to parse mapping: No handler for type [",
                          es_type, "] declared on field [", field, "]"));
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
                                        ParseField(name, property.value()));
      }
    } else {
      ParseRootParameter(key, value, out);
    }
  }
  return out;
}

bool HasEsValue(simdjson::ondemand::value value) {
  switch (value.type().value()) {
    case JsonType::null:
      return false;
    case JsonType::array: {
      bool found = false;
      for (auto element : value.get_array()) {
        found |= HasEsValue(element.value());
      }
      return found;
    }
    default:
      return true;
  }
}

void MapEsFields(duckdb::ClientContext& context, const duckdb::RoleAccess& role,
                 std::string_view index, std::span<const EsUnmappedDoc> docs) {
  duckdb::CatalogEntryRetriever retriever{context, role};
  const auto table = FindEsTable(duckdb::AclMode::NoRights, retriever, index);
  if (table && EsDynamicOf(*table) != EsDynamic::True) {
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                      ERR_MSG("no such index [", index, "]"));
    }
    CreateEsIndex(context, role, index, mapping);
  } else if (!mapping.properties.empty()) {
    AddEsFields(context, role, index, mapping);
  }
}

void PutEsMapping(duckdb::ClientContext& context, std::string_view index,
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
    try {
      ChangeEsMapping(context, index, [&](const duckdb::RoleAccess& role) {
        AddEsFields(context, role, index, mapping);
      });
      return;
    } catch (const std::exception& error) {
      if (attempt == kAttempts ||
          !IsEsMappingRace(
            irs::pg::ToSqlError(duckdb::ErrorData{error}).errcode)) {
        throw;
      }
    }
  }
}

void ChangeEsMapping(
  duckdb::ClientContext& context, std::string_view index,
  absl::FunctionRef<void(const duckdb::RoleAccess&)> change) {
  const duckdb::TaskScheduler::BlockingScope blocking;
  const absl::MutexLock guard{&MappingLock(context, index)};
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
