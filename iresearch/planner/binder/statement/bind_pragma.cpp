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

#include <memory>
#include <utility>
#include <vector>

#include "catalog/builtin.h"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parsed_data/bound_pragma_info.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/statement/pragma_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/planner/operator/logical_pragma.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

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
  ErrorData error;
  const auto chosen = FunctionBinder{*this}.BindFunction(
    info.name, overloads, positional, named, parameters.values,
    parameters.named_parameters, error);
  if (!chosen.IsValid()) {
    error.AddQueryLocation(statement.stmt_location);
    error.Throw();
  }
  const auto& function = *overloads.GetFunctionByOffset(chosen.GetIndex());
  if (function.query) {
    auto parser = Parser::GetBuiltinParser();
    parser.ParseQuery(function.query(context, parameters));
    if (parser.statements.size() != 1) {
      ClientContext::ThrowSeveralStatements();
    }
    return Bind(*parser.statements.front());
  }
  GetStatementProperties().return_type = StatementReturnType::QUERY_RESULT;
  return {
    .plan = std::make_unique<LogicalPragma>(
      std::make_unique<BoundPragmaInfo>(
        function, std::move(parameters.values),
        std::move(parameters.named_parameters))),
    .types = {LogicalType::BOOLEAN},
    .names = {"Success"},
  };
}

}  // namespace duckdb
