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

#include "connector/functions/es_alias.h"
#include "connector/functions/es_bulk.h"

namespace sdb::connector {

enum class EsDynamic : uint8_t {
  False,
  True,
  Strict,
};

struct EsFieldMapping {
  std::string type;
  // The `keyword` subfields and their ignore_above, empty = no limit.
  std::map<std::string, std::string, std::less<>> fields;
  std::string ignore_above;
  std::string format;
  std::string meta;
  std::string analyzer;
  bool store = false;
  // By parameter: search_analyzer and search_quote_analyzer.
  std::map<std::string, std::string> search_analyzers;
};

struct EsTypeMapping {
  std::map<std::string, EsFieldMapping, std::less<>> properties;
  std::optional<std::string> dynamic;
  // From the settings of a new index, by name.
  std::map<std::string, std::string> analyzers;
  // The other parameters, by the tag that keeps them, as JSON.
  std::map<std::string_view, std::string> tags;
};

inline constexpr std::string_view kEsDynamicTag = "es.dynamic";
// Numbered, with the name as the value: tag names ignore case.
inline constexpr std::string_view kEsDisabledTag = "es.disabled.";
inline constexpr std::string_view kEsDateDetectionTag = "es.date_detection";
inline constexpr std::string_view kEsTemplatesTag = "es.dynamic_templates";
inline constexpr std::string_view kEsDisabledType = "object";
inline constexpr std::string_view kEsFieldsTag = "es.fields.";
inline constexpr std::string_view kEsIgnoreAboveTag = "es.ignore_above";
inline constexpr std::string_view kEsMetaTag = "es.meta";
inline constexpr std::string_view kEsAnalyzerTag = "es.analyzer";
inline constexpr std::string_view kEsFormatTag = "es.format";
inline constexpr std::string_view kEsStoreTag = "es.store";

irs::containers::FlatHashSet<std::string> EsDisabledFields(
  const duckdb::TableCatalogEntry& table);
// Made by a version without analyzers, or with SQL. Such an index keeps folding
// accents and reading dates leniently.
bool IsOldEsIndex(const duckdb::TableCatalogEntry& table);
EsDynamic EsDynamicOf(const duckdb::TableCatalogEntry& table);
std::string_view EsTag(const duckdb::ColumnDefinition& column,
                       std::string_view name);

[[noreturn]] void RefuseEsMapping(std::string_view reason);

EsTypeMapping ParseEsMapping(simdjson::ondemand::object mapping);

class EsAnalyzers;

// Refuses `dynamic_templates` that can't map any value in an index with the
// analyzers.
void CheckEsTemplates(const EsTypeMapping& mapping,
                      const EsAnalyzers& analyzers);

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
