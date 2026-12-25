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

#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/table_function.hpp>
#include <memory>
#include <string>
#include <string_view>

namespace sdb::connector {

inline constexpr std::string_view kEsSchema = "es";
inline constexpr std::string_view kEsIdColumn = "_id";
// The names of the fields that a document has in `_source` alone, since their
// value doesn't fit them. Only in an index with a field that allows this.
inline constexpr std::string_view kEsIgnoredColumn = "_ignored";
inline constexpr std::string_view kEsSourceColumn = "_source";

struct EsIndexBindData final : duckdb::TableFunctionData {
  std::string index;
  std::string body;
  bool internal = false;
};

struct EsOnceState final : duckdb::GlobalTableFunctionState {
  duckdb::RoleAccess role;
  bool done = false;

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
    auto state = std::make_unique<EsOnceState>();
    state->role = duckdb::Role(context, input.bound_role);
    return state;
  }
};

duckdb::optional_ptr<duckdb::TableCatalogEntry> FindEsTable(
  duckdb::AclMode use, duckdb::CatalogEntryRetriever& retriever,
  std::string_view index);

// internal = with what only a search needs to know.
std::string EsMappings(duckdb::ClientContext& context,
                       duckdb::TableCatalogEntry& table, bool internal);

std::unique_ptr<duckdb::FunctionData> BindEsIndexArgs(
  duckdb::TableFunctionBindInput& input);

void RegisterEsKeyword(duckdb::BuiltinFunctions& loader);
void RegisterEsAsciiFold(duckdb::BuiltinFunctions& loader);
std::string EsAsciiFolded(std::string_view text);
void RegisterEsIndexFunctions(duckdb::BuiltinFunctions& loader);
void RegisterEsAliases(duckdb::BuiltinFunctions& loader);
void RegisterEsDoc(duckdb::BuiltinFunctions& loader);
void RegisterEsBulk(duckdb::BuiltinFunctions& loader);
void RegisterEsActions(duckdb::BuiltinFunctions& loader);
void RegisterEsUpdate(duckdb::BuiltinFunctions& loader);

}  // namespace sdb::connector
