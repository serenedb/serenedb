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
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/planner/operator/logical_update.hpp>
#include <memory>
#include <string>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "connector/row_checks.h"
#include "connector/search_sink_rows.h"

namespace sdb::connector {

class SereneDBSearchUpdate final : public duckdb::PhysicalOperator {
 public:
  SereneDBSearchUpdate(duckdb::PhysicalPlan& plan, const catalog::Object& table,
                       RowRules rules, duckdb::LogicalUpdate& update,
                       duckdb::PhysicalOperator& child);

  std::string GetName() const final { return "UPDATE"; }
  duckdb::InsertionOrderPreservingMap<std::string> ParamsToString() const final;

  bool IsSink() const final { return true; }
  bool ParallelSink() const final { return true; }
  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const final;
  std::unique_ptr<duckdb::LocalSinkState> GetLocalSinkState(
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
  std::unique_ptr<duckdb::GlobalSourceState> GetGlobalSourceState(
    duckdb::ClientContext& context) const final;
  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
    duckdb::OperatorSourceInput& input) const final;

 private:
  catalog::Oid _table = 0;
  RowRules _rules;
  std::vector<PatchedColumn> _patched;
  std::vector<RowRules::NotNull> _patched_not_null;
  std::vector<duckdb::column_t> _new_row;
  std::vector<duckdb::LogicalType> _row_types;
  std::vector<duckdb::idx_t> _old_row;
  duckdb::idx_t _row_id = 0;
  duckdb::RowIdHandling _row_id_handling;
  bool _return_chunk = false;
  bool _patch = false;
};

}  // namespace sdb::connector
