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
#include <string_view>

#include "server/catalog/plan_uses.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/session/prepared_statement_data.hpp"

namespace duckdb {

struct PlannedAhead {
  std::string_view Query() const { return statement->unbound_statement->query; }

  std::shared_ptr<const PreparedStatementData> statement;
  sdb::catalog::PlanUses::Numbers planned_at;
  std::shared_ptr<Binder> binder;
  std::unique_ptr<LogicalOperator> plan;
};

}  // namespace duckdb
