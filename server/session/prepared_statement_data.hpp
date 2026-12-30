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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/timestamp.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/parser/statement_type.hpp"
#include "server/planner/bound_parameter_data.hpp"
#include "server/planner/bound_parameter_map.hpp"
#include "server/planner/column_origin.hpp"
#include "server/planner/planning_reads.hpp"

namespace duckdb {

class ClientContext;
class PhysicalPlan;
class SQLStatement;

bool IsSameForClient(const LogicalType& before, const LogicalType& after);

class PreparedStatementData {
 public:
  explicit PreparedStatementData(StatementType type);
  ~PreparedStatementData();

  bool NeedsValues() const;
  bool RequireRebind(ClientContext& context,
                     const identifier_map_t<BoundParameterData>& values) const;
  bool IsCurrent(ClientContext& context) const;
  std::shared_ptr<PlanningReads> TakeReads(ClientContext& context);
  void PopulateMissingParameterValues(
    ClientContext& context, identifier_map_t<BoundParameterData>& values) const;
  void Bind(ClientContext& context,
            const identifier_map_t<BoundParameterData>& values);
  bool TryGetType(const Identifier& identifier, LogicalType& result) const;

  StatementType statement_type;
  bool integer_division = false;
  std::unique_ptr<SQLStatement> unbound_statement;
  std::shared_ptr<sdb::catalog::PlanUses> uses;
  std::unique_ptr<PhysicalPlan> physical_plan;
  std::shared_ptr<PlanningReads> reads;
  std::vector<Identifier> names;
  std::vector<LogicalType> types;
  std::vector<sdb::pg::ColumnOrigin> origins;
  StatementProperties properties;
  bound_parameter_map_t value_map;
  identifier_map_t<LogicalType> parameter_type_hints;
};

class PreparedStatementEntry {
 public:
  explicit PreparedStatementEntry(std::shared_ptr<PreparedStatementData> plan);

  void Replan(std::shared_ptr<PreparedStatementData> replanned);
  void MakeCustomPlanOf(std::shared_ptr<PreparedStatementEntry> statement);
  void CountExecution(bool planned);

  std::shared_ptr<PreparedStatementData> plan;
  timestamp_tz_t prepare_time;
  idx_t generic_plans = 0;
  idx_t custom_plans = 0;
  bool from_sql = false;

 private:
  bool unexecuted_replan = false;
  std::shared_ptr<PreparedStatementEntry> custom_plan_of;
};

}  // namespace duckdb
