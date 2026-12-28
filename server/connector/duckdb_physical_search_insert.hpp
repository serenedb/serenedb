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

#include <bitset>
#include <iresearch/common/types/data_chunk.hpp>
#include <memory>
#include <string>
#include <vector>

#include "catalog/object.hpp"
#include "connector/column_id.hpp"
#include "connector/row_checks.hpp"
#include "connector/search_sink_rows.hpp"
#include "connector/table_write.hpp"
#include "search/conflict_target.hpp"
#include "search/writes.hpp"

namespace sdb::connector {

void AppendRows(duckdb::ClientContext& context, const catalog::Object& table,
                absl::FunctionRef<bool(duckdb::DataChunk&)> fill);

class SereneDBSearchInsert : public TableWrite {
 public:
  SereneDBSearchInsert(duckdb::PhysicalPlan& plan, const catalog::Object& table,
                       RowRules rules, std::vector<duckdb::LogicalType> types,
                       duckdb::idx_t estimated_cardinality,
                       std::vector<duckdb::idx_t> returned);

  std::string GetName() const override { return "INSERT"; }

  duckdb::OperatorPartitionInfo RequiredPartitionInfo() const final {
    return {false, DEFAULT_ROW_GROUP_SIZE};
  }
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

  void MarkMergeInsert(search::KeyConflict conflict) noexcept {
    _conflict = conflict;
  }

 protected:
  const RowRules _rules;
  const std::vector<duckdb::idx_t> _returned;
  search::KeyConflict _conflict = search::KeyConflict::Unique;
};

class SereneDBSearchUpsert final : public SereneDBSearchInsert {
 public:
  SereneDBSearchUpsert(duckdb::PhysicalPlan& plan, const catalog::Object& table,
                       RowRules rules, std::vector<duckdb::LogicalType> types,
                       duckdb::idx_t estimated_cardinality,
                       std::vector<duckdb::idx_t> returned, bool replace,
                       bool in_place, search::ConflictTarget target,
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
  using Rows = std::bitset<STANDARD_VECTOR_SIZE>;

  void AddWritten(WrittenRows& written, duckdb::DataChunk& chunk,
                  const Rows& replaced) const;

  bool _replace;
  bool _in_place;
  search::ConflictTarget _target;
  std::vector<PatchedColumn> _patched;
};

}  // namespace sdb::connector
