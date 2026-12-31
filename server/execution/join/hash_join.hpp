////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/execution/join/comparison_join.hpp"
#include "server/execution/operator.hpp"

namespace duckdb {

class JoinHashTable;

//! The places of columns, ordered by column
using ColumnPlaces = std::vector<std::pair<idx_t, idx_t>>;

//! Residual predicate information for hash joins
struct ResidualPredicateInfo {
  ColumnPlaces build_input_to_layout_map;
  ColumnPlaces probe_input_to_probe_map;
  std::vector<LogicalType> probe_types;

  ResidualPredicateInfo() = default;
  std::unique_ptr<ResidualPredicateInfo> Copy() const {
    auto result = std::make_unique<ResidualPredicateInfo>();
    result->build_input_to_layout_map = build_input_to_layout_map;
    result->probe_input_to_probe_map = probe_input_to_probe_map;
    result->probe_types = probe_types;
    return result;
  }
};

//! PhysicalHashJoin represents a hash loop join between two tables
class PhysicalHashJoin : public PhysicalComparisonJoin {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::HASH_JOIN;

  struct JoinProjectionColumns {
    std::vector<idx_t> col_idxs;
    std::vector<LogicalType> col_types;
  };

 public:
  PhysicalHashJoin(PhysicalPlan& physical_plan, LogicalOperator& op,
                   PhysicalOperator& left, PhysicalOperator& right,
                   std::vector<JoinCondition> conds, JoinType join_type,
                   std::span<const ProjectionIndex> left_projection_map,
                   std::span<const ProjectionIndex> right_projection_map,
                   std::vector<LogicalType> mark_types,
                   idx_t estimated_cardinality,
                   std::unique_ptr<JoinFilterPushdownInfo> pushdown_info);
  PhysicalHashJoin(PhysicalPlan& physical_plan, LogicalOperator& op,
                   PhysicalOperator& left, PhysicalOperator& right,
                   std::vector<JoinCondition> cond, JoinType join_type,
                   idx_t estimated_cardinality)
    : PhysicalHashJoin(physical_plan, op, left, right, std::move(cond),
                       join_type, {}, {}, {}, estimated_cardinality, nullptr) {}

  //! Initialize HT for this operator
  std::unique_ptr<JoinHashTable> InitializeHashTable(
    ClientContext& context, idx_t initial_radix_bits) const;

  //! The types of the join keys
  std::vector<LogicalType> condition_types;

  //! The indices/types of the payload columns
  JoinProjectionColumns payload_columns;
  //! The indices/types of the lhs columns that need to be output
  JoinProjectionColumns lhs_output_columns;
  //! The indices/types of the rhs columns that need to be output
  JoinProjectionColumns rhs_output_columns;

  //! The types of the correlation keys of a MARK join
  std::vector<LogicalType> mark_types;

  std::unique_ptr<ResidualPredicateInfo> residual_info;
  //! For probe phase (includes predicate columns)
  JoinProjectionColumns lhs_probe_columns;
  //! Mapping from lhs_output_columns positions to lhs_probe_columns positions
  std::vector<idx_t> lhs_output_in_probe;

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

 public:
  // Operator Interface
  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const override;

  bool ParallelOperator() const override { return true; }
  PipelineExternalInputSupport GetExternalInputSupport() const override {
    return PipelineExternalInputSupport::SUPPORTED;
  }
  PipelineExternalInputCost GetExternalInputCost() const override {
    return PipelineExternalInputCost::SERIALIZED_FANOUT;
  }
  void InitializeOutputChunk(Allocator& allocator,
                             DataChunk& chunk) const override;

 protected:
  // CachingOperator Interface
  OperatorResultType ExecuteInternal(ExecutionContext& context,
                                     DataChunk& input, DataChunk& chunk,
                                     GlobalOperatorState& gstate,
                                     OperatorState& state) const override;

  // Source interface
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;

  //! Becomes a source when it is an external join
  bool IsSource() const override { return true; }

  bool ParallelSource() const override { return true; }

 public:
  // Sink Interface
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;

  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  void SetPreserveBuildForRecursiveReuse(bool preserve) const;
  bool CanPreserveBuildForRecursiveReuse() const;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  void PrepareFinalize(ClientContext& context,
                       GlobalSinkState& global_state) const override;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;

  bool IsSink() const override { return true; }
  bool ParallelSink() const override { return true; }
  bool HasMultipleSources() const;

 private:
  mutable std::atomic<uint8_t> multiple_sources{0};
  static void ExtractResidualPredicateColumns(
    std::unique_ptr<Expression>& predicate, idx_t probe_column_count,
    std::vector<idx_t>& probe_column_ids, std::vector<idx_t>& build_column_ids);

  void InitializeResidualPredicate(std::span<const LogicalType> lhs_input_types,
                                   std::span<const idx_t> probe_cols);

  void InitializeBuildSide(
    std::span<const LogicalType> lhs_input_types,
    std::span<const LogicalType> rhs_input_types,
    std::span<const ProjectionIndex> right_projection_map,
    std::span<const idx_t> build_cols);
  void MapResidualBuildColumns(std::span<const LogicalType> lhs_input_types,
                               std::span<const LogicalType> rhs_input_types,
                               std::span<const idx_t> build_cols,
                               const irs::containers::FlatHashMap<idx_t, idx_t>&
                                 build_columns_in_conditions,
                               ColumnPlaces& build_input_to_layout);
};

}  // namespace duckdb
