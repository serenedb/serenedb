////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <absl/functional/function_ref.h>

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/object.hpp"
#include "server/execution/dml/row_checks.hpp"
#include "server/execution/dml/table_write.hpp"
#include "server/execution/index/sink_rows.hpp"
#include "server/planner/operator/insert.hpp"
#include "server/planner/operator/row_id_handling.hpp"
#include "server/storage/keys/conflict_target.hpp"
#include "server/storage/writes.hpp"

namespace sdb::connector {

void AppendRows(duckdb::ClientContext& context, const catalog::Object& table,
                absl::FunctionRef<bool(duckdb::DataChunk&)> fill);

class SereneDBSearchInsert : public TableWrite {
 public:
  SereneDBSearchInsert(duckdb::PhysicalPlan& plan, const catalog::Object& table,
                       RowRules rules, std::vector<duckdb::LogicalType> types,
                       duckdb::idx_t estimated_cardinality, bool return_chunk,
                       InsertOrder order,
                       duckdb::RowIdHandling row_id_handling);

  std::string GetName() const override { return "INSERT"; }

  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const override;
  std::unique_ptr<duckdb::LocalSinkState> GetLocalSinkState(
    duckdb::ExecutionContext& context) const override;
  duckdb::SinkResultType Sink(duckdb::ExecutionContext& context,
                              duckdb::DataChunk& chunk,
                              duckdb::OperatorSinkInput& input) const override;
  duckdb::SinkCombineResultType Combine(
    duckdb::ExecutionContext& context,
    duckdb::OperatorSinkCombineInput& input) const override;
  duckdb::SinkFinalizeType Finalize(
    duckdb::Pipeline& pipeline, duckdb::Event& event,
    duckdb::ClientContext& context,
    duckdb::OperatorSinkFinalizeInput& input) const override;

  void Return(duckdb::LogicalInsert& insert) {
    _returned_columns = std::move(insert.returned);
    _passed = insert.passed.size();
  }

  void MarkMergeInsert() noexcept {
    _conflict = search::KeyConflict::Upsert;
    _order = InsertOrder::Any;
  }

  // The rows are those that an upsert didn't find by its `target`
  void MarkUpserted(search::ConflictTarget target) {
    _target = std::move(target);
  }

 protected:
  std::unique_ptr<search::ConflictArbiter> Arbitrate(
    duckdb::ClientContext& context,
    const std::shared_ptr<search::Store>& store) const;

  search::KeyConflict _conflict = search::KeyConflict::Unique;
  std::optional<search::ConflictTarget> _target;
  const duckdb::RowIdHandling _row_id_handling;
  const RowRules _rules;
  size_t _passed = 0;
};

class SereneDBSearchUpsert final : public SereneDBSearchInsert {
 public:
  SereneDBSearchUpsert(duckdb::PhysicalPlan& plan, const catalog::Object& table,
                       RowRules rules, std::vector<duckdb::LogicalType> types,
                       duckdb::idx_t estimated_cardinality, bool return_chunk,
                       InsertOrder order, duckdb::RowIdHandling row_id_handling,
                       bool replace, bool in_place,
                       search::ConflictTarget target,
                       std::vector<PatchedColumn> patched);

  duckdb::InsertionOrderPreservingMap<std::string> ParamsToString() const final;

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
    duckdb::Pipeline& pipeline, duckdb::Event& event,
    duckdb::ClientContext& context,
    duckdb::OperatorSinkFinalizeInput& input) const final;

 private:
  bool _replace;
  bool _in_place;
  std::vector<PatchedColumn> _patched;
};

}  // namespace sdb::connector
