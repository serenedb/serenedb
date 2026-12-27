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

#pragma once

#include <absl/functional/function_ref.h>
#include <absl/time/time.h>
#include <simdjson.h>

#include <iresearch/main/client_context.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/scope.hpp"
#include "connector/functions/es_alias.hpp"
#include "connector/functions/es_bulk.hpp"
#include "connector/functions/es_date.hpp"
#include "utils/json_builder.hpp"

namespace sdb::connector {

enum class EsDynamic : uint8_t {
  False,
  True,
  Strict,
};

inline constexpr std::string_view kEsVectorType = "dense_vector";

struct EsFieldMapping {
  std::string type;
  // The parameters that aren't at their default: text without its quotes,
  // anything else as JSON.
  std::map<std::string, std::string, std::less<>> parameters;
  // The subfields.
  std::map<std::string, EsFieldMapping, std::less<>> fields;

  std::string_view Get(std::string_view parameter) const;
  // Whether the inverted index has the field.
  bool Indexed() const {
    return type != "constant_keyword" && type != "binary" &&
           (type != kEsVectorType || Get("index_options").contains("hnsw")) &&
           Get("index") != "false";
  }
};

// What the settings of a new index define, by name.
struct EsIndexSettings {
  std::map<std::string, std::string> analyzers;
  std::map<std::string, std::string> normalizers;
  std::map<std::string, std::string> similarities;
  // What the index keeps of them.
  catalog::Tags tags;
};

struct EsTypeMapping {
  std::map<std::string, EsFieldMapping, std::less<>> properties;
  std::optional<std::string> dynamic;
  EsIndexSettings settings;
  // The other parameters, by the tag that keeps them, as JSON.
  std::map<std::string_view, std::string> tags;
};

inline constexpr std::string_view kEsDynamicTag = "es.dynamic";
// Followed by the name of the field.
inline constexpr std::string_view kEsDisabledTag = "es.disabled.";
// Followed by the name of the alias, with the path as the value.
inline constexpr std::string_view kEsFieldAliasTag = "es.alias.";
inline constexpr std::string_view kEsAliasType = "alias";
inline constexpr std::string_view kEsDateDetectionTag = "es.date_detection";
inline constexpr std::string_view kEsTemplatesTag = "es.dynamic_templates";
inline constexpr std::string_view kEsSettingsTag = "es.settings";
// Settings that writes read, only where they aren't the default.
inline constexpr std::string_view kEsCoerceTag = "es.mapping.coerce";
inline constexpr std::string_view kEsMaxResultWindowTag =
  "es.max_result_window";
inline constexpr std::string_view kEsIgnoreMalformedTag =
  "es.mapping.ignore_malformed";
inline constexpr std::string_view kEsDisabledType = "object";
// Of a column: its parameters by name, and its subfields as JSON. The type only
// if the column and its index don't tell.
inline constexpr std::string_view kEsParameterTag = "es.";
inline constexpr std::string_view kEsFieldsTag = "es.fields.";
inline constexpr std::string_view kEsTypeTag = "es.type";
inline constexpr std::string_view kEsFormatTag = "es.format";
inline constexpr std::string_view kEsIgnoreAboveTag = "es.ignore_above";
inline constexpr std::string_view kEsMetaTag = "es.meta";
inline constexpr std::string_view kEsAnalyzerTag = "es.analyzer";

// How the inverted index has a `keyword` that isn't the plain column: a
// subfield or a field with an ignore_above. Predicates have to use the same
// expression.
inline constexpr std::string_view kEsKeywordFunction = "sdb_es_keyword";
// The text of a `text` subfield: its value, told from that of the others by the
// name of the subfield.
inline constexpr std::string_view kEsTextFunction = "sdb_es_text";
inline constexpr std::string_view kEsBooleanFunction = "sdb_es_boolean";
inline constexpr std::string_view kEsNoIgnoreAbove = "2147483647";

// Calls `each` with what follows the prefix in the name of a tag, and its
// value.
template<typename Each>
void ForEachEsTag(const catalog::Tags& tags, std::string_view prefix,
                  Each&& each) {
  for (auto it = tags.lower_bound(prefix);
       it != tags.end() && it->first.starts_with(prefix); ++it) {
    each(std::string_view{it->first}.substr(prefix.size()), it->second);
  }
}

irs::containers::FlatHashSet<std::string> EsDisabledFields(
  const catalog::TableDefinition& table);
// The other names of fields, with what they stand for.
irs::containers::FlatHashMap<std::string, std::string> EsFieldAliases(
  const catalog::TableDefinition& table);
[[noreturn]] void ThrowEsAliasWrite(std::string_view field);
EsDynamic EsDynamicOf(const catalog::TableDefinition& table);
std::string_view EsTag(const catalog::Column& column, std::string_view name);

[[noreturn]] void RefuseEsMapping(std::string_view reason);

// What a kept parameter of a field of the type is without a `value`.
std::string_view EsParameterValue(std::string_view parameter,
                                  std::string_view type,
                                  std::string_view value);

// `,"name":value` as a mapping shows it.
void AppendEsParameter(sdb::utils::JsonBuilder& sb, std::string_view name,
                       std::string_view value);
std::string EsFieldJson(const EsFieldMapping& field);
// Of a column, without its subfields.
EsFieldMapping EsColumnMapping(const catalog::Column& column,
                               std::string_view type);
EsFieldMapping ParseEsField(std::string_view name, std::string_view json);

EsTypeMapping ParseEsMapping(simdjson::ondemand::object mapping);

class EsAnalyzers;
class EsSimilarities;

// Refuses `dynamic_templates` that can't map any value in an index with the
// analyzers.
void CheckEsTemplates(const EsTypeMapping& mapping,
                      const EsAnalyzers& analyzers,
                      const EsSimilarities& similarities);

// The fields that a `copy_to` as the mapping keeps it names.
std::vector<std::string> EsCopyTargets(std::string_view copy_to);

// Whether the value is JSON all the way down. A valid one that has a number out
// of range or is nested too deep for simdjson can't be iterated afterwards.
bool IsJson(simdjson::ondemand::value value);

bool HasEsValue(simdjson::ondemand::value value);

// The first name of a dotted path.
inline std::string_view EsTopName(std::string_view path) {
  return path.substr(0, path.find('.'));
}

void ValidateEsFieldName(std::string_view index, std::string_view name);

duckdb::LogicalType EsTypeToLogical(const EsFieldMapping& field);

// Whether the column alone doesn't tell the type.
bool IsEsTypeTagged(std::string_view es_type);

// What the tag or the column tells of the type; the index tells a text apart
// from a keyword.
std::string_view EsColumnType(const catalog::Column& column);

// How a document's value becomes the column's, where the column's type doesn't
// tell.
struct EsFieldRule {
  enum class Kind : uint8_t {
    Date,
    Binary,
    GeoPoint,
    HalfFloat,
    ScaledFloat,
    Constant,
    Vector,
  };

  Kind kind;
  std::optional<EsDateFormat> format = {};
  double factor = 1;
  // The value that every document has, empty = the first one decides.
  std::string constant = {};
  // Of the vectors, empty if they are not indexed.
  std::string similarity = {};
};

std::optional<EsFieldRule> EsFieldRuleOf(
  std::string_view es_type,
  absl::FunctionRef<std::string_view(std::string_view)> parameter);

void CreateEsIndex(duckdb::ClientContext& context,
                   const catalog::RunScope* scope, std::string_view index,
                   const EsTypeMapping& mapping);

void AddEsFields(duckdb::ClientContext& context, const catalog::RunScope* scope,
                 std::string_view index, const EsTypeMapping& mapping);

void SetEsSettings(duckdb::ClientContext& context,
                   const catalog::RunScope* scope, std::string_view index,
                   std::string_view body, bool preserve);

struct EsUnmappedDoc {
  EsWriteItem* item;
  std::string_view source;
  const char* limit;
  bool update = false;
};

// Creates the index if it is missing and maps the fields the documents
// introduce, in their order. A document that cannot be stored gets its error
// and maps nothing. Without `create`, or when the name has become an alias, a
// missing index is left alone.
void MapEsFields(duckdb::ClientContext& context, const catalog::RunScope* scope,
                 std::string_view index, std::span<const EsUnmappedDoc> docs,
                 bool create);

// Maps the fields in every index the expression names, or in none.
void PutEsMapping(duckdb::ClientContext& context, std::string_view expression,
                  const EsIndicesOptions& options, bool write_index_only,
                  std::string_view body);

// Changes the settings of every index the expression names, or of none.
void PutEsSettings(duckdb::ClientContext& context, std::string_view expression,
                   const EsIndicesOptions& options, bool preserve,
                   std::string_view body);

void ChangeEsMapping(duckdb::ClientContext& context,
                     std::span<const std::string> indices,
                     absl::FunctionRef<void(const catalog::RunScope*)> change);

// Waits for a mapping change of the index that is under way.
void AwaitEsMapping(duckdb::ClientContext& context, std::string_view index);
// Waits until the commits under way are visible.
void AwaitEsCommits();
// Waits for the transaction that changes the index and for the commits under
// way, so that the next statement sees what they did. False = the transaction
// is still open. All waits of a request share the time that is left.
bool AwaitEsConflict(duckdb::ClientContext& context, std::string_view index,
                     absl::Duration& left);

inline constexpr absl::Duration kEsConflictWait = absl::Seconds(10);

bool IsEsMappingRace(int errcode) noexcept;

}  // namespace sdb::connector
