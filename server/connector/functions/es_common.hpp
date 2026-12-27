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

#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "catalog/lookup.hpp"
#include "catalog/relation.hpp"
#include "catalog/rights.hpp"
#include "catalog/scope.hpp"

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
  std::shared_ptr<const catalog::RunScope> scope;
};

duckdb::QualifiedName InEsSchema(std::string_view name);

// Also finds what the role has no right to see; rights are still checked when
// an object is used.
catalog::Lookup WithoutRights(const catalog::Lookup& lookup);

duckdb::FunctionSignature EsArguments(
  std::span<const duckdb::LogicalType> types);

void RunEsStatement(duckdb::ClientContext& context,
                    const catalog::RunScope* scope,
                    duckdb::SQLStatement&& statement);

std::optional<catalog::LocalRelation> FindEsTable(const catalog::Lookup& lookup,
                                                  std::string_view index,
                                                  catalog::AclMode use);
catalog::LocalRelation GetEsTable(const catalog::Lookup& lookup,
                                  std::string_view index, catalog::AclMode use);

// internal = with what only a search needs to know.
std::string EsMappings(const catalog::LocalRelation& table, bool internal);

std::unique_ptr<duckdb::FunctionData> BindEsIndexArgs(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input);

// Fails with its argument where it is evaluated. Unlike error() it isn't
// volatile, so a sub-query with it can still be joined.
inline constexpr std::string_view kEsFailFunction = "sdb_es_fail";

void RegisterEsKeyword(duckdb::BuiltinFunctions& loader);
void RegisterEsGeo(duckdb::BuiltinFunctions& loader);
void RegisterEsVector(duckdb::BuiltinFunctions& loader);
void RegisterEsIp(duckdb::BuiltinFunctions& loader);
void RegisterEsAsciiFold(duckdb::BuiltinFunctions& loader);
std::string EsAsciiFolded(std::string_view text);
void RegisterEsIndexFunctions(duckdb::BuiltinFunctions& loader);
void RegisterEsAliases(duckdb::BuiltinFunctions& loader);
void RegisterEsDoc(duckdb::BuiltinFunctions& loader);
void RegisterEsBulk(duckdb::BuiltinFunctions& loader);
void RegisterEsActions(duckdb::BuiltinFunctions& loader);
void RegisterEsUpdate(duckdb::BuiltinFunctions& loader);
void RegisterEsCopy(duckdb::BuiltinFunctions& loader);

}  // namespace sdb::connector
