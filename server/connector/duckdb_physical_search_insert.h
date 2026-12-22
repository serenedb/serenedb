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

#include <iresearch/duckdb.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/planner/bound_constraint.hpp>
#include <iresearch/planner/parsed_data/bound_create_table_info.hpp>
#include <memory>
#include <vector>

#include "catalog/entry/search_table.h"
#include "connector/column_id.h"
#include "search/writes.h"

namespace sdb::connector {

enum class InsertOrder : uint8_t {
  Any,
  OneThread,
  Batches,
};

InsertOrder PlanInsertOrder(duckdb::ClientContext& context,
                            duckdb::PhysicalOperator& source, bool sorted);

class SereneDBSearchInsert : public duckdb::PhysicalOperator {
 public:
  // Insert mode: pre-existing target table. `return_chunk` is RETURNING: the
  // operator then hands back the rows it inserted rather than their count, and
  // `types` is the whole row.
  SereneDBSearchInsert(
    duckdb::PhysicalPlan& plan, const catalog::SearchTableEntry& table,
    std::vector<std::unique_ptr<duckdb::BoundConstraint>> constraints,
    std::vector<duckdb::LogicalType> types, duckdb::idx_t estimated_cardinality,
    bool return_chunk, InsertOrder order);

  // CTAS mode: create the target table from `info` in GetGlobalSinkState.
  SereneDBSearchInsert(duckdb::PhysicalPlan& plan,
                       std::unique_ptr<duckdb::BoundCreateTableInfo> info,
                       duckdb::idx_t estimated_cardinality, InsertOrder order);

  std::string GetName() const final {
    return _ctas_info ? "CREATE_TABLE_AS" : "INSERT";
  }

  bool IsSink() const final { return true; }
  bool ParallelSink() const final { return _order != InsertOrder::OneThread; }
  bool SinkOrderDependent() const final {
    return _order == InsertOrder::OneThread;
  }
  duckdb::PipelineExternalInputSupport GetExternalInputSupport() const final {
    return _order == InsertOrder::Batches
             ? duckdb::PipelineExternalInputSupport::SUPPORTED
             : duckdb::PipelineExternalInputSupport::UNSUPPORTED;
  }
  duckdb::OperatorPartitionInfo RequiredPartitionInfo() const final;
  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const override;
  std::unique_ptr<duckdb::LocalSinkState> GetLocalSinkState(
    duckdb::ExecutionContext& context) const override;
  duckdb::SinkResultType Sink(duckdb::ExecutionContext& context,
                              duckdb::DataChunk& chunk,
                              duckdb::OperatorSinkInput& input) const override;
  duckdb::SinkNextBatchType NextBatch(
    duckdb::ExecutionContext& context,
    duckdb::OperatorSinkNextBatchInput& input) const final;
  duckdb::SinkNextBatchType UpdateMinBatchIndex(
    duckdb::ExecutionContext& context,
    duckdb::OperatorSinkNextBatchInput& input) const final;
  duckdb::SinkCombineResultType Combine(
    duckdb::ExecutionContext& context,
    duckdb::OperatorSinkCombineInput& input) const override;
  duckdb::SinkFinalizeType Finalize(
    duckdb::Pipeline& pipeline, duckdb::Event& event,
    duckdb::ClientContext& context,
    duckdb::OperatorSinkFinalizeInput& input) const override;

  std::unique_ptr<duckdb::GlobalSourceState> GetGlobalSourceState(
    duckdb::ClientContext& context) const final;
  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
    duckdb::OperatorSourceInput& input) const final;
  bool IsSource() const final { return true; }

  void MarkMergeInsert(search::KeyConflict conflict) noexcept {
    _conflict = conflict;
    _order = InsertOrder::Any;
  }

 protected:
  void InitSinkState(duckdb::ClientContext& context,
                     duckdb::GlobalSinkState& state) const;
  void InitLocalState(duckdb::ClientContext& context,
                      duckdb::LocalSinkState& state) const;

  // Insert mode: the pre-existing target. Unset in CTAS mode, where the table
  // does not exist until the sink runs.
  duckdb::optional_ptr<const catalog::SearchTableEntry> _table;
  std::vector<std::unique_ptr<duckdb::BoundConstraint>> _constraints;
  bool _return_chunk = false;
  InsertOrder _order;
  search::KeyConflict _conflict = search::KeyConflict::Unique;

 private:
  // CTAS mode only -- mutually exclusive with _table; null in insert mode.
  // It carries the target schema, so nothing has to resolve one.
  std::unique_ptr<duckdb::BoundCreateTableInfo> _ctas_info;
};

struct ReplacedColumn {
  irs::field_id field = 0;
  duckdb::LogicalType type;
  duckdb::idx_t input = 0;
};

class SereneDBSearchUpsert final : public SereneDBSearchInsert {
 public:
  SereneDBSearchUpsert(
    duckdb::PhysicalPlan& plan, const catalog::SearchTableEntry& table,
    std::vector<std::unique_ptr<duckdb::BoundConstraint>> constraints,
    std::vector<duckdb::LogicalType> types, duckdb::idx_t estimated_cardinality,
    bool return_chunk, InsertOrder order, bool replace, bool in_place,
    std::vector<ColumnId> target, std::vector<ReplacedColumn> patched,
    std::vector<duckdb::PhysicalIndex> assigned);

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
  std::vector<ColumnId> _target;
  std::vector<ReplacedColumn> _patched;
  std::vector<duckdb::PhysicalIndex> _assigned;
};

}  // namespace sdb::connector
