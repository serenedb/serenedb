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

#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/parsed_data/bound_create_table_info.hpp>
#include <vector>

namespace duckdb {

class ClickHouseInsert final : public PhysicalOperator {
 public:
  ClickHouseInsert(PhysicalPlan& physical_plan, LogicalOperator& op,
                   TableCatalogEntry& table,
                   std::vector<PhysicalIndex> columns);
  ClickHouseInsert(PhysicalPlan& physical_plan, LogicalOperator& op,
                   SchemaCatalogEntry& schema,
                   std::unique_ptr<BoundCreateTableInfo> info);

  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const final;
  bool IsSource() const final { return true; }

  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const final;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const final;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const final;
  bool IsSink() const final { return true; }
  bool ParallelSink() const final { return false; }

  std::string GetName() const final;
  InsertionOrderPreservingMap<std::string> ParamsToString() const final;

 private:
  optional_ptr<TableCatalogEntry> _table;
  optional_ptr<SchemaCatalogEntry> _schema;
  std::unique_ptr<BoundCreateTableInfo> _info;
  std::vector<PhysicalIndex> _columns;
};

}  // namespace duckdb
