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
#include <simdjson.h>

#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/column_definition.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "connector/functions/es_alias.h"
#include "connector/functions/es_bulk.h"
#include "utils/json_builder.h"

namespace sdb::connector {

using EsTags = decltype(duckdb::CreateInfo::tags);

enum class EsDynamic : uint8_t {
  False,
  True,
  Strict,
};

struct EsFieldMapping {
  std::string type;
  // The parameters that aren't at their default: text without its quotes,
  // anything else as JSON.
  std::map<std::string, std::string, std::less<>> parameters;
  // The subfields.
  std::map<std::string, EsFieldMapping, std::less<>> fields;

  std::string_view Get(std::string_view parameter) const;
  // Whether the inverted index has the field.
  bool Indexed() const { return Get("index") != "false"; }
};

// What the settings of a new index define, by name.
struct EsIndexSettings {
  std::map<std::string, std::string> analyzers;
  std::map<std::string, std::string> normalizers;
  std::map<std::string, std::string> similarities;
  // What the index keeps of them.
  EsTags tags;
};

struct EsTypeMapping {
  std::map<std::string, EsFieldMapping, std::less<>> properties;
  std::optional<std::string> dynamic;
  EsIndexSettings settings;
  // The other parameters, by the tag that keeps them, as JSON.
  std::map<std::string_view, std::string> tags;
};

inline constexpr std::string_view kEsDynamicTag = "es.dynamic";
// Numbered, with the name as the value: tag names ignore case.
inline constexpr std::string_view kEsDisabledTag = "es.disabled.";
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
inline constexpr std::string_view kEsNoIgnoreAbove = "2147483647";

irs::containers::FlatHashSet<std::string> EsDisabledFields(
  const duckdb::TableCatalogEntry& table);
EsDynamic EsDynamicOf(const duckdb::TableCatalogEntry& table);
std::string_view EsTag(const duckdb::ColumnDefinition& column,
                       std::string_view name);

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
EsFieldMapping EsColumnMapping(const duckdb::ColumnDefinition& column,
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

bool HasEsValue(simdjson::ondemand::value value);

// The first name of a dotted path.
inline std::string_view EsTopName(std::string_view path) {
  return path.substr(0, path.find('.'));
}

void ValidateEsFieldName(std::string_view index, std::string_view name);

duckdb::LogicalType EsTypeToLogical(std::string_view field,
                                    std::string_view es_type);

void CreateEsIndex(duckdb::ClientContext& context,
                   const duckdb::RoleAccess& role, std::string_view index,
                   const EsTypeMapping& mapping);

void AddEsFields(duckdb::ClientContext& context, const duckdb::RoleAccess& role,
                 std::string_view index, const EsTypeMapping& mapping);

void SetEsSettings(duckdb::ClientContext& context,
                   const duckdb::RoleAccess& role, std::string_view index,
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
void MapEsFields(duckdb::ClientContext& context, const duckdb::RoleAccess& role,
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
                     absl::FunctionRef<void(const duckdb::RoleAccess&)> change);

// Waits for a mapping change of the index that is under way.
void AwaitEsMapping(duckdb::ClientContext& context, std::string_view index);
// Waits until the commits under way are visible.
void AwaitEsCommits();
// Waits for the transaction that a catalog change of the connection lost to,
// else for one that drops the index, else, if the name is no index, for the
// commits under way, so that the next statement sees what they did. False = the
// transaction is still open.
bool AwaitEsConflict(duckdb::ClientContext& context, std::string_view index);

bool IsEsMappingRace(int errcode) noexcept;

}  // namespace sdb::connector
