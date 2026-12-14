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

#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/common/index_vector.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <optional>
#include <string>

namespace duckdb {

class ClickHouseMutation final : public PhysicalOperator {
 public:
  ClickHouseMutation(PhysicalPlan& physical_plan, LogicalOperator& op,
                     TableCatalogEntry& table, std::string key,
                     std::optional<idx_t> row_id,
                     std::vector<PhysicalIndex> columns,
                     std::vector<std::unique_ptr<Expression>> expressions);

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
  TableCatalogEntry& _table;
  std::optional<idx_t> _row_id;
  std::vector<PhysicalIndex> _columns;
  std::vector<std::unique_ptr<Expression>> _expressions;
  std::string _key;
};

}  // namespace duckdb
