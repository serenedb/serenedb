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

#include "iresearch/main/prepared_statement.hpp"

#include "iresearch/main/prepared_statement_data.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/parser/statement/execute_statement.hpp"

namespace duckdb {

PreparedStatement::PreparedStatement(
  const std::shared_ptr<ClientContext>& context, std::string name,
  std::shared_ptr<PreparedStatementData> plan)
  : _context{context}, _name{std::move(name)}, _plan{std::move(plan)} {
  D_ASSERT(_plan->unbound_statement);
}

PreparedStatement::PreparedStatement(ErrorData error)
  : _error{std::move(error)} {}

PreparedStatement::~PreparedStatement() {
  if (const auto context = _context.lock()) {
    context->RemovePreparedStatement(_name);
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

const identifier_map_t<idx_t>& PreparedStatement::GetNamedParameterMap() const {
  return GetStatement().named_param_map;
}

bool PreparedStatement::TryGetParameterType(std::string_view name,
                                            LogicalType& type) const {
  return _plan->TryGetType(name, type);
}

std::shared_ptr<ClientContext> PreparedStatement::RequireContext() const {
  if (HasError()) {
    throw InvalidInputException(
      "Attempting to execute an unsuccessfully prepared statement!");
  }
  auto context = _context.lock();
  if (!context) {
    throw InvalidInputException(
      "Attempting to execute a prepared statement after its connection was "
      "closed!");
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

std::unique_ptr<QueryResult> PreparedStatement::Execute(
  const std::vector<Value>& values, const QueryParameters& parameters) {
  try {
    return RequireContext()->RunInternalStatement(ExecuteWith(values),
                                                  parameters);
  } catch (const std::exception& ex) {
    return std::make_unique<QueryResult>(ErrorData{ex});
  }
}

std::unique_ptr<QueryResult> PreparedStatement::Submit(
  const std::vector<Value>& values, const QueryParameters& parameters) {
  try {
    return RequireContext()->SubmitInternalStatement(ExecuteWith(values),
                                                     parameters);
  } catch (const std::exception& ex) {
    return std::make_unique<QueryResult>(ErrorData{ex});
  }
}

}  // namespace duckdb
