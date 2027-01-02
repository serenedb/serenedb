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

#include "server/execution/collection/tuple_data_layout.hpp"
#include "server/execution/join/join.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/operator/spatial_join.hpp"

namespace duckdb {

class PhysicalSpatialJoin final : public PhysicalJoin {
 public:
  static constexpr auto TYPE = PhysicalOperatorType::SPATIAL_JOIN;

  struct PairColumn {
    bool of_left;
    idx_t column;
    LogicalType type;
  };

  struct PairFilter {
    std::unique_ptr<Expression> condition;
    std::vector<PairColumn> columns;
  };

  PhysicalSpatialJoin(PhysicalPlan& physical_plan, LogicalSpatialJoin& op,
                      PhysicalOperator& left, PhysicalOperator& right);

  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const final;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const final;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const final;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const final;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const final;
  bool IsSink() const final { return true; }
  bool ParallelSink() const final { return true; }

  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const final;
  bool ParallelOperator() const final { return true; }

  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const final;
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const final;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const final;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const final;
  bool IsSource() const final { return PropagatesBuildSide(join_type); }
  bool ParallelSource() const final { return true; }

  InsertionOrderPreservingMap<std::string> ParamsToString() const final;

  SpatialJoinConditions conditions;
  PairFilter cheap;
  PairFilter costly;
  PairFilter counted;
  std::vector<SpatialFilterTarget> filter_targets;

  std::shared_ptr<TupleDataLayout> layout;
  std::vector<idx_t> stored_columns;
  std::vector<idx_t> left_output;
  std::vector<idx_t> right_output;
  idx_t found_offset = 0;
  bool keeps_shapes = false;

 protected:
  OperatorResultType ExecuteInternal(ExecutionContext& context,
                                     DataChunk& input, DataChunk& chunk,
                                     GlobalOperatorState& gstate,
                                     OperatorState& state) const final;
};

}  // namespace duckdb
