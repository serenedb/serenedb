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

#include <memory>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/bound_parameter_data.hpp"
#include "server/planner/bound_parameter_map.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class PreparedStatementData;

class Planner {
 public:
  explicit Planner(ClientContext& context);

  Planner(const Planner&) = delete;
  Planner& operator=(const Planner&) = delete;

  static std::unique_ptr<LogicalOperator> Decorrelate(
    Binder& binder, std::unique_ptr<LogicalOperator> bound);
  void CreatePlan(std::unique_ptr<SQLStatement> statement,
                  const identifier_map_t<BoundParameterData>& arguments = {},
                  bool has_values = true);
  std::shared_ptr<PreparedStatementData> PrepareSQLStatement(
    std::unique_ptr<SQLStatement> statement, bool keep,
    const identifier_map_t<BoundParameterData>* values = nullptr);
  void RequireValues() const;
  void Optimize();

  ClientContext& context;
  std::shared_ptr<Binder> binder;
  std::unique_ptr<LogicalOperator> plan;
  std::vector<Identifier> names;
  std::vector<LogicalType> types;
  identifier_map_t<LogicalType> parameter_type_hints;
  StatementProperties properties;
  bound_parameter_map_t value_map;
};

}  // namespace duckdb
