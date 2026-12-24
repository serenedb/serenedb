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

#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "connector/column_id.h"
#include "connector/row_checks.h"
#include "connector/search_sink_rows.h"
#include "search/writes.h"

namespace sdb::connector {

void AppendRows(duckdb::ClientContext& context, const catalog::Object& table,
                duckdb::ColumnDataCollection& rows);

class SereneDBSearchInsert : public duckdb::PhysicalOperator {
 public:
  SereneDBSearchInsert(duckdb::PhysicalPlan& plan, const catalog::Object& table,
                       RowRules rules, std::vector<duckdb::LogicalType> types,
                       duckdb::idx_t estimated_cardinality, bool return_chunk);

  std::string GetName() const override { return "INSERT"; }

  bool IsSink() const final { return true; }
  bool ParallelSink() const final { return true; }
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

  std::unique_ptr<duckdb::GlobalSourceState> GetGlobalSourceState(
    duckdb::ClientContext& context) const final;
  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
    duckdb::OperatorSourceInput& input) const final;
  bool IsSource() const final { return true; }

  void MarkMergeInsert(search::KeyConflict conflict) noexcept {
    _conflict = conflict;
  }

 protected:
  SereneDBSearchInsert(duckdb::PhysicalPlan& plan,
                       duckdb::idx_t estimated_cardinality);

  virtual const catalog::Object& Target(duckdb::ClientContext& context) const;

  catalog::Oid _table = 0;
  std::optional<const RowRules> _rules;
  bool _return_chunk = false;
  search::KeyConflict _conflict = search::KeyConflict::Unique;
};

class SereneDBSearchUpsert final : public SereneDBSearchInsert {
 public:
  SereneDBSearchUpsert(duckdb::PhysicalPlan& plan, const catalog::Object& table,
                       RowRules rules, std::vector<duckdb::LogicalType> types,
                       duckdb::idx_t estimated_cardinality, bool return_chunk,
                       bool replace, bool in_place,
                       std::vector<ColumnId> target,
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
  std::vector<ColumnId> _target;
  std::vector<PatchedColumn> _patched;
};

}  // namespace sdb::connector
