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

#include "server/session/prepared_statement.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/parser/statement/execute.hpp"
#include "server/session/prepared_statement_data.hpp"

namespace duckdb {

PreparedStatement::PreparedStatement(
  const std::shared_ptr<sdb::ConnectionContext>& context, std::string name,
  std::shared_ptr<PreparedStatementData> plan)
  : _context{context}, _name{std::move(name)}, _plan{std::move(plan)} {
  D_ASSERT(_plan->unbound_statement);
}

PreparedStatement::PreparedStatement(irs::pg::SqlErrorData error,
                                     std::string_view failed_query)
  : _error{std::move(error)},
    _failed_query{_error.cursorpos > 0 ? failed_query : ""} {}

PreparedStatement::~PreparedStatement() {
  if (const auto context = _context.lock()) {
    context->RemovePreparedStatement(_name);
  }
}

void PreparedStatement::ThrowIfError() const {
  if (HasError()) {
    irs::ThrowSqlError(_error);
  }
}

bool PreparedStatement::IsCurrent() const {
  const auto context = _context.lock();
  return context && context->IsCurrent(_name, _plan);
}

const SQLStatement& PreparedStatement::GetStatement() const {
  return *_plan->unbound_statement;
}

StatementType PreparedStatement::GetStatementType() const {
  return _plan->statement_type;
}

const StatementProperties& PreparedStatement::GetStatementProperties() const {
  return _plan->properties;
}

const std::vector<LogicalType>& PreparedStatement::GetTypes() const {
  return _plan->types;
}

const std::vector<Identifier>& PreparedStatement::GetNames() const {
  return _plan->names;
}

const std::vector<sdb::pg::ColumnOrigin>& PreparedStatement::GetOrigins()
  const {
  return _plan->origins;
}

const identifier_map_t<idx_t>& PreparedStatement::GetNamedParameterMap() const {
  return GetStatement().named_param_map;
}

bool PreparedStatement::TryGetParameterType(std::string_view name,
                                            LogicalType& type) const {
  return _plan->TryGetType(name, type);
}

void PreparedStatement::ThrowExcess(std::vector<std::string_view> names) {
  absl::c_sort(names);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Parameter argument/count mismatch, identifiers of the excess "
            "parameters: ",
            absl::StrJoin(names, ", ")));
}

void PreparedStatement::ThrowMissing(std::vector<Missing> parameters) {
  absl::c_sort(parameters, [](const Missing& lhs, const Missing& rhs) {
    return lhs.position < rhs.position;
  });
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Values were not provided for the following parameters: ",
            absl::StrJoin(parameters, ", ",
                          [](std::string* out, const Missing& parameter) {
                            absl::StrAppend(out, parameter.name);
                          })));
}

std::shared_ptr<sdb::ConnectionContext> PreparedStatement::RequireContext()
  const {
  if (HasError()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_SQL_STATEMENT_NAME),
      ERR_MSG("Attempting to execute an unsuccessfully prepared statement!"));
  }
  auto context = _context.lock();
  if (!context) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONNECTION_DOES_NOT_EXIST),
                    ERR_MSG("Attempting to execute a prepared statement after "
                            "its connection was closed!"));
  }
  return context;
}

std::unique_ptr<SQLStatement> PreparedStatement::ExecuteWith(
  const std::vector<Value>& values) const {
  auto execute = std::make_unique<ExecuteStatement>();
  execute->name = Identifier{_name};
  execute->query = GetQuery();
  execute->stmt_location = QueryLocation{0, execute->query.size()};
  execute->bound_values.reserve(values.size());
  for (size_t i = 0; i < values.size(); ++i) {
    execute->bound_values.emplace(Identifier{absl::StrCat(i + 1)},
                                  BoundParameterData{values[i]});
  }
  return execute;
}

std::shared_ptr<const PreparedStatementData> PreparedStatement::Describe(
  const std::vector<Value>& values) const {
  return _plan->properties.bound_all_parameters
           ? _plan
           : RequireContext()->BindStatement(ExecuteWith(values));
}

std::unique_ptr<QueryResult> PreparedStatement::Execute(
  const std::vector<Value>& values, const QueryParameters& parameters) {
  try {
    return RequireContext()->RunInternalStatement(ExecuteWith(values),
                                                  parameters);
  } catch (const std::exception& ex) {
    return std::make_unique<QueryResult>(irs::pg::ToSqlError(ex));
  }
}

std::unique_ptr<QueryResult> PreparedStatement::Submit(
  const std::vector<Value>& values, const QueryParameters& parameters) {
  try {
    return RequireContext()->SubmitInternalStatement(ExecuteWith(values),
                                                     parameters);
  } catch (const std::exception& ex) {
    return std::make_unique<QueryResult>(irs::pg::ToSqlError(ex));
  }
}

}  // namespace duckdb
