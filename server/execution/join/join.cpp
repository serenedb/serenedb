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

#include "server/execution/join/join.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "server/execution/join/hash_join.hpp"
#include "server/execution/pipeline/meta_pipeline.hpp"
#include "server/execution/pipeline/pipeline.hpp"

namespace duckdb {

bool PhysicalJoin::EmptyResultIfRHSIsEmpty() const {
  // then no row of the LHS has a match
  return DropsUnmatched(join_type, 0);
}

OperatorResultType PhysicalJoin::JoinEmptyRight(
  DataChunk& left, DataChunk& result, bool has_null,
  optional_ptr<const std::vector<idx_t>> left_columns) const {
  if (EmptyResultIfRHSIsEmpty()) {
    return OperatorResultType::FINISHED;
  }
  const auto kept = left_columns ? left_columns->size() : left.ColumnCount();
  for (idx_t i = 0; i < kept; i++) {
    result.data[i].Reference(left.data[left_columns ? (*left_columns)[i] : i]);
  }
  for (idx_t i = kept; i < result.ColumnCount(); i++) {
    ConstantVector::SetNull(result.data[i], count_t(left.size()));
  }
  if (join_type == JoinType::MARK && !has_null) {
    auto& mark = result.data.back();
    ConstantVector::SetNull(mark, false);
    ConstantVector::GetData<bool>(mark)[0] = false;
  }
  result.SetCardinalityUnsafe(left.size());
  return OperatorResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Pipeline Construction
//===--------------------------------------------------------------------===//
void PhysicalJoin::BuildJoinPipelines(Pipeline& current,
                                      MetaPipeline& meta_pipeline,
                                      PhysicalOperator& op, bool build_rhs) {
  op.op_state.reset();
  op.sink_state.reset();

  // 'current' is the probe pipeline: add this operator
  auto& state = meta_pipeline.GetState();
  state.AddPipelineOperator(current, op);

  // save the last added pipeline to set up dependencies later (in case we need
  // to add a child pipeline)
  std::vector<std::shared_ptr<Pipeline>> pipelines_so_far;
  meta_pipeline.GetPipelines(pipelines_so_far, false);
  auto& last_pipeline = *pipelines_so_far.back();

  std::vector<std::shared_ptr<Pipeline>> dependencies;
  optional_ptr<MetaPipeline> last_child_ptr;
  if (build_rhs) {
    // on the RHS (build side), we construct a child MetaPipeline with this
    // operator as its sink
    auto& child_meta_pipeline = meta_pipeline.CreateChildMetaPipeline(
      current, op, MetaPipelineType::JOIN_BUILD);
    child_meta_pipeline.Build(op.children[1]);
    if (op.children[1].get().CanSaturateThreads(current.GetClientContext())) {
      // if the build side can saturate all available threads,
      // we don't just make the LHS pipeline depend on the RHS, but recursively
      // all LHS children too. this prevents breadth-first plan evaluation
      child_meta_pipeline.GetPipelines(dependencies, false);
      last_child_ptr = meta_pipeline.GetLastChild();
    }
  }

  // continue building the current pipeline on the LHS (probe side)
  op.children[0].get().BuildPipelines(current, meta_pipeline);

  if (last_child_ptr) {
    // the pointer was set, set up the dependencies
    meta_pipeline.AddRecursiveDependencies(dependencies, *last_child_ptr);
  }

  switch (op.type) {
    case PhysicalOperatorType::POSITIONAL_JOIN:
      // Positional joins are always outer
      meta_pipeline.CreateChildPipeline(current, op, last_pipeline);
      return;
    case PhysicalOperatorType::CROSS_PRODUCT:
      return;
    default:
      break;
  }

  // Join can become a source operator if it's RIGHT/OUTER, or if the hash join
  // goes out-of-core
  if (downCast<PhysicalJoin>(op).IsSource()) {
    meta_pipeline.CreateChildPipeline(current, op, last_pipeline);
  }
}

void PhysicalJoin::BuildSinkBothPipelines(Pipeline& current,
                                          MetaPipeline& meta_pipeline,
                                          std::string_view joins) {
  D_ASSERT(children.size() == 2);
  if (meta_pipeline.HasRecursiveCTE()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(joins, " are not supported in recursive CTEs yet"));
  }
  op_state.reset();
  sink_state.reset();

  // becomes a source after both children fully sink their data
  meta_pipeline.GetState().SetPipelineSource(current, *this);

  // Create one child meta pipeline that will hold the LHS and RHS pipelines
  auto& child_meta_pipeline =
    meta_pipeline.CreateChildMetaPipeline(current, *this);

  // Build out RHS first because that is the order the join planner expects.
  auto rhs_pipeline = child_meta_pipeline.GetBasePipeline();
  children[1].get().BuildPipelines(*rhs_pipeline, child_meta_pipeline);

  // Build out LHS
  auto& lhs_pipeline = child_meta_pipeline.CreatePipeline();
  children[0].get().BuildPipelines(lhs_pipeline, child_meta_pipeline);

  // Despite having the same sink, LHS and everything created after it need
  // their own (same) PipelineFinishEvent
  child_meta_pipeline.AddFinishEvent(lhs_pipeline);
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
PhysicalJoin::GetSources() const {
  auto result = children[0].get().GetSources();
  if (IsSource()) {
    result.emplace_back(*this);
  }
  return result;
}

std::vector<idx_t> PhysicalJoin::FillProjectionMap(
  const PhysicalOperator& child,
  std::span<const ProjectionIndex> projection_map) {
  const auto child_count = child.GetTypes().size();

  std::vector<idx_t> result;
  if (projection_map.empty()) {
    // no projections - fill with all children
    result.reserve(child_count);
    for (idx_t i = 0; i < child_count; ++i) {
      result.emplace_back(i);
    }
  } else {
    for (auto& entry : projection_map) {
      if (entry >= child_count) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Projection map entry ", entry.GetIndex(), " out of range"));
      }
      result.emplace_back(entry);
    }
  }
  return result;
}

}  // namespace duckdb
