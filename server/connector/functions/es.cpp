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

#include "connector/functions/es.hpp"

#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/binder/statement/ddl.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>
#include <variant>

#include "catalog/object.hpp"
#include "connector/functions/es_common.hpp"

namespace sdb::connector {

duckdb::QualifiedName InEsSchema(std::string_view name) {
  duckdb::QualifiedName result{duckdb::Identifier{name}};
  result.schema = duckdb::Identifier{kEsSchema};
  return result;
}

catalog::Lookup WithoutRights(const catalog::Lookup& lookup) {
  auto acting = lookup.ActsAs();
  acting.lookups = &catalog::RoleAccess::System();
  return {lookup.Context(), lookup.View(), lookup.Scope(), acting};
}

duckdb::FunctionSignature EsArguments(
  std::span<const duckdb::LogicalType> types) {
  duckdb::FunctionSignature signature;
  for (const auto& type : types) {
    signature.AddParameter(type);
  }
  return signature;
}

void RunEsStatement(duckdb::ClientContext& context,
                    const catalog::RunScope* scope,
                    duckdb::SQLStatement&& statement) {
  const auto binder = duckdb::Binder::CreateBinder(context);
  binder->Enter(
    binder->NewScope(WithoutRights(catalog::RunLookup(context, scope))));
  duckdb::RunStatement(*binder, std::move(statement));
}

std::optional<catalog::LocalRelation> FindEsTable(const catalog::Lookup& lookup,
                                                  std::string_view index,
                                                  catalog::AclMode use) {
  const auto name = InEsSchema(index);
  auto found = lookup.FindRelation({.name = name, .use = use});
  auto* table = found ? std::get_if<catalog::LocalRelation>(&*found) : nullptr;
  if (!table || table->object->header.kind != catalog::Kind::Table) {
    return std::nullopt;
  }
  return std::move(*table);
}

catalog::LocalRelation GetEsTable(const catalog::Lookup& lookup,
                                  std::string_view index,
                                  catalog::AclMode use) {
  auto table = FindEsTable(lookup, index, use);
  if (!table) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                    ERR_MSG("no such index [", index, "]"));
  }
  return *std::move(table);
}

std::unique_ptr<duckdb::FunctionData> BindEsIndexArgs(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input) {
  auto data = std::make_unique<EsIndexBindData>();
  if (!input.inputs.empty()) {
    if (input.inputs[0].IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("index name cannot be NULL"));
    }
    data->index = input.inputs[0].GetValue<std::string>();
  }
  if (input.inputs.size() >= 2 && !input.inputs[1].IsNull()) {
    data->body = input.inputs[1].GetValue<std::string>();
  }
  if (input.binder) {
    data->scope = input.binder->GetRunScope();
  }
  return data;
}

namespace {

[[noreturn]] void FailFunction(duckdb::DataChunk& input,
                               duckdb::ExpressionState&, duckdb::Vector&) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG(input.data[0].GetValue(0).ToString()));
}

}  // namespace

void RegisterEsFunctions(duckdb::BuiltinFunctions& loader) {
  RegisterEsIndexFunctions(loader);
  RegisterEsAliases(loader);
  RegisterEsKeyword(loader);
  RegisterEsGeo(loader);
  RegisterEsVector(loader);
  RegisterEsIp(loader);
  RegisterEsAsciiFold(loader);
  RegisterEsDoc(loader);
  RegisterEsBulk(loader);
  RegisterEsActions(loader);
  RegisterEsUpdate(loader);
  loader.AddFunction(duckdb::ScalarFunction{duckdb::Identifier{kEsFailFunction},
                                            {duckdb::LogicalType::VARCHAR},
                                            duckdb::LogicalType::DOUBLE,
                                            FailFunction});
  RegisterEsCopy(loader);
}

}  // namespace sdb::connector
