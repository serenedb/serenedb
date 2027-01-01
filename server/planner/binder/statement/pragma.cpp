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

#include "server/parser/statement/pragma.hpp"

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/builtin.hpp"
#include "server/function/binder.hpp"
#include "server/parser/info/bound_pragma.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/operator/pragma.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

BoundStatement Binder::Bind(PragmaStatement& statement) {
  auto& info = *statement.info;
  ConstantBinder constant{*this, context, "PRAGMA value"};
  std::vector<std::unique_ptr<Expression>> positional;
  positional.reserve(info.parameters.size());
  for (auto& parameter : info.parameters) {
    positional.push_back(constant.Bind(parameter));
  }
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> named;
  named.reserve(info.named_parameters.size());
  for (auto& [name, parameter] : info.named_parameters) {
    named.emplace_back(name, constant.Bind(parameter));
  }

  using sdb::catalog::NameSet;
  const QualifiedName name{info.name};
  const sdb::catalog::Asked asked{
    .name = name,
    .location = statement.stmt_location,
  };
  const auto* pragma = GetLookup().Find(NameSet::Pragmas, asked);
  if (!pragma && sdb::catalog::Builtins::Get().Find(
                   sdb::catalog::Kind::TableFunction, info.name)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("Pragma Function with name \"", info.name,
              "\" does not exist, but a table function with the same name "
              "exists, try `CALL ",
              info.name, "(...)`"));
  }
  if (!pragma) {
    pragma = &GetLookup().Get(NameSet::Pragmas, asked);
  }
  Execute(*pragma);

  const auto& overloads =
    pragma->As<sdb::catalog::PragmaFunctionDefinition>().functions;
  FunctionParameters parameters;
  std::unique_ptr<irs::pg::SqlErrorData> error;
  const auto chosen = FunctionBinder{*this}.BindFunction(
    info.name, overloads, positional, named, parameters.values,
    parameters.named_parameters, error);
  if (!chosen.IsValid()) {
    SetLocation(*error, statement.stmt_location);
    irs::ThrowSqlError(std::move(*error));
  }
  const auto& function = *overloads.GetFunctionByOffset(chosen.GetIndex());
  if (function.query) {
    auto parser = Parser::GetBuiltinParser();
    parser.ParseQuery(function.query(context, parameters));
    if (parser.statements.size() != 1) {
      sdb::ConnectionContext::ThrowSeveralStatements();
    }
    return Bind(*parser.statements.front());
  }
  GetStatementProperties().return_type = StatementReturnType::QUERY_RESULT;
  return {
    .plan = std::make_unique<LogicalPragma>(std::make_unique<BoundPragmaInfo>(
      function, std::move(parameters.values),
      std::move(parameters.named_parameters))),
    .types = {LogicalType::BOOLEAN},
    .names = {"Success"},
  };
}

}  // namespace duckdb
