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

#include <cstdint>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "catalog/definition.hpp"
#include "catalog/lookup.hpp"
#include "catalog/relation.hpp"
#include "catalog/rights.hpp"
#include "catalog/scope.hpp"

namespace sdb::connector {

inline constexpr std::string_view kEsSchema = "es";
inline constexpr std::string_view kEsIdColumn = "_id";
inline constexpr std::string_view kEsSourceColumn = "_source";
inline constexpr std::string_view kEsKeywordSuffix = ".keyword";

enum class EsDynamic : uint8_t {
  False,
  True,
  Strict,
};

EsDynamic EsDynamicOf(const catalog::TableDefinition& table);

struct EsIndexBindData final : duckdb::TableFunctionData {
  std::string index;
  std::string body;
  std::shared_ptr<const catalog::RunScope> scope;
};

duckdb::QualifiedName InEsSchema(std::string_view name);

std::optional<catalog::LocalRelation> FindEsTable(const catalog::Lookup& lookup,
                                                  std::string_view index,
                                                  catalog::AclMode use);
catalog::LocalRelation GetEsTable(const catalog::Lookup& lookup,
                                  std::string_view index, catalog::AclMode use);

std::unique_ptr<duckdb::FunctionData> BindEsIndexArgs(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input);

void RegisterEsIndexFunctions(duckdb::BuiltinFunctions& loader);
void RegisterEsDoc(duckdb::BuiltinFunctions& loader);
void RegisterEsBulk(duckdb::BuiltinFunctions& loader);
void RegisterEsActions(duckdb::BuiltinFunctions& loader);

}  // namespace sdb::connector
