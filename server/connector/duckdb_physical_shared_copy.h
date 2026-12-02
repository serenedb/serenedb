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

#include <duckdb/execution/physical_operator.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/planner/operator/logical_create_table.hpp>
#include <duckdb/planner/parsed_data/bound_create_table_info.hpp>
#include <string>

#include "catalog/catalog.h"
#include "catalog/entry/search_table.h"

namespace sdb::connector {

class SereneDBSharedCopy final : public duckdb::PhysicalOperator {
 public:
  SereneDBSharedCopy(duckdb::PhysicalPlan& plan,
                     duckdb::unique_ptr<duckdb::BoundCreateTableInfo> info,
                     const catalog::SearchTableEntry& source,
                     duckdb::idx_t estimated_cardinality);

  std::string GetName() const final { return "CREATE_TABLE_AS"; }
  duckdb::InsertionOrderPreservingMap<std::string> ParamsToString() const final;

  bool IsSource() const final { return true; }
  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
    duckdb::OperatorSourceInput& input) const final;

 private:
  duckdb::unique_ptr<duckdb::BoundCreateTableInfo> _info;
  const catalog::SearchTableEntry& _source;
};

void RegisterSharedCopy(duckdb::DatabaseInstance& db);

duckdb::optional_ptr<duckdb::PhysicalOperator> PlanSharedCopy(
  duckdb::ClientContext& context, duckdb::PhysicalPlanGenerator& planner,
  catalog::SereneDBCatalog& catalog, duckdb::LogicalCreateTable& op,
  const duckdb::PhysicalOperator& plan);

}  // namespace sdb::connector
