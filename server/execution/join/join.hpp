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

#include "server/execution/operator.hpp"
#include "server/planner/operator/comparison_join.hpp"

namespace duckdb {

//! PhysicalJoin represents the base class of the join operators
class PhysicalJoin : public CachingPhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::INVALID;

 public:
  PhysicalJoin(PhysicalPlan& physical_plan, LogicalOperator& op,
               PhysicalOperatorType type, JoinType join_type,
               idx_t estimated_cardinality)
    : CachingPhysicalOperator(physical_plan, type, op.types,
                              estimated_cardinality),
      join_type(join_type) {}

  JoinType join_type;

 public:
  bool EmptyResultIfRHSIsEmpty() const;
  //! The join of 'left' with no rows, some of them may have been left out as
  //! their keys were NULL
  OperatorResultType JoinEmptyRight(DataChunk& left, DataChunk& result,
                                    bool has_null = false) const;

  static void ConstructSemiJoinResult(DataChunk& left, DataChunk& result,
                                      bool found_match[]);
  static void ConstructAntiJoinResult(DataChunk& left, DataChunk& result,
                                      bool found_match[]);
  static void ConstructMarkJoinResult(
    DataChunk& join_keys, DataChunk& left, DataChunk& result,
    bool found_match[], bool has_null,
    optional_ptr<const bool> found_unknown = nullptr);

  static std::vector<idx_t> FillProjectionMap(
    const PhysicalOperator& child,
    std::span<const ProjectionIndex> projection_map);

 public:
  static void BuildJoinPipelines(Pipeline& current, MetaPipeline& meta_pipeline,
                                 PhysicalOperator& op, bool build_rhs = true);
  void BuildPipelines(Pipeline& current, MetaPipeline& meta_pipeline) override {
    PhysicalJoin::BuildJoinPipelines(current, meta_pipeline, *this);
  }
  std::vector<std::reference_wrapper<const PhysicalOperator>> GetSources()
    const override;

  OrderPreservationType SourceOrder() const override {
    return OrderPreservationType::NO_ORDER;
  }
  OrderPreservationType OperatorOrder() const override {
    return OrderPreservationType::NO_ORDER;
  }
  bool SinkOrderDependent() const override { return false; }
};

}  // namespace duckdb
