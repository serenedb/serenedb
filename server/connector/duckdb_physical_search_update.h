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

#include <iresearch/common/enums/row_id_handling.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/planner/bound_constraint.hpp>
#include <iresearch/planner/column_binding.hpp>
#include <memory>
#include <string>
#include <vector>

#include "catalog/entry/search_table.h"

namespace sdb::connector {

class SereneDBSearchUpdate final : public duckdb::PhysicalOperator {
 public:
  // `return_chunk` is RETURNING: the operator then hands back the rows as it
  // left them rather than their count, and `types` is the whole row.
  SereneDBSearchUpdate(
    duckdb::PhysicalPlan& plan, const catalog::SearchTableEntry& table,
    duckdb::vector<duckdb::PhysicalIndex> columns,
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> expressions,
    duckdb::vector<duckdb::unique_ptr<duckdb::BoundConstraint>> constraints,
    duckdb::vector<duckdb::LogicalType> types,
    duckdb::idx_t estimated_cardinality, bool return_chunk,
    bool capture_old_rows, duckdb::vector<duckdb::idx_t> old_row_columns,
    duckdb::RowIdHandling row_id_handling, bool patch,
    duckdb::idx_t update_column_count);

  std::string GetName() const final;
  duckdb::InsertionOrderPreservingMap<std::string> ParamsToString() const final;

  bool IsSink() const final { return true; }
  bool ParallelSink() const final { return true; }
  duckdb::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const final;
  duckdb::unique_ptr<duckdb::LocalSinkState> GetLocalSinkState(
    duckdb::ExecutionContext& context) const final;
  duckdb::SinkResultType Sink(duckdb::ExecutionContext& context,
                              duckdb::DataChunk& chunk,
                              duckdb::OperatorSinkInput& input) const final;
  duckdb::SinkCombineResultType Combine(
    duckdb::ExecutionContext& context,
    duckdb::OperatorSinkCombineInput& input) const final;
  duckdb::SinkFinalizeType Finalize(
    duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext&,
    duckdb::OperatorSinkFinalizeInput& input) const final;

  bool IsSource() const final { return true; }
  duckdb::unique_ptr<duckdb::GlobalSourceState> GetGlobalSourceState(
    duckdb::ClientContext& context) const final;
  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
    duckdb::OperatorSourceInput& input) const final;

 private:
  const catalog::SearchTableEntry& _table;
  duckdb::vector<duckdb::PhysicalIndex> _columns;
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> _expressions;
  duckdb::vector<duckdb::unique_ptr<duckdb::BoundConstraint>> _constraints;
  duckdb::vector<duckdb::idx_t> _old_row_columns;
  bool _return_chunk = false;
  bool _capture_old_rows = false;
  bool _patch = false;
  duckdb::idx_t _update_column_count = 0;
  duckdb::RowIdHandling _row_id_handling;
};

}  // namespace sdb::connector
