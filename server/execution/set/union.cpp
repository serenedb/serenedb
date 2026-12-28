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

#include "server/execution/set/union.hpp"

#include "server/execution/pipeline/meta_pipeline.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/thread_context.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

PhysicalUnion::PhysicalUnion(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types_p,
  const ArenaLinkedList<std::reference_wrapper<PhysicalOperator>>& children_p,
  idx_t estimated_cardinality, bool allow_out_of_order)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::UNION,
                     std::move(types_p), estimated_cardinality),
    allow_out_of_order(allow_out_of_order) {
  for (auto& child : children_p) {
    children.push_back(child);
  }
}

//===--------------------------------------------------------------------===//
// Pipeline Construction
//===--------------------------------------------------------------------===//
static bool ContainsSink(PhysicalOperator& op) {
  if (op.IsSink()) {
    return true;
  }
  for (auto& child : op.children) {
    if (ContainsSink(child)) {
      return true;
    }
  }
  return false;
}

void PhysicalUnion::BuildPipelines(Pipeline& current,
                                   MetaPipeline& meta_pipeline) {
  op_state.reset();
  sink_state.reset();

  // order matters if any of the downstream operators are order dependent,
  // or if the sink preserves order, but does not support batch indices to do so
  auto sink = meta_pipeline.GetSink();
  bool order_matters = false;
  if (!allow_out_of_order) {
    order_matters = true;
  }
  if (current.IsOrderDependent()) {
    order_matters = true;
  }
  if (sink) {
    if (Settings::Get<PreserveInsertionOrderSetting>(
          current.GetClientContext()) &&
        sink->SinkOrderDependent()) {
      order_matters = true;
    }
    auto partition_info = sink->RequiredPartitionInfo();
    if (partition_info.batch_index) {
      order_matters = true;
    }
    if (!sink->ParallelSink()) {
      order_matters = true;
    }
  }

  // create union pipelines that has identical dependencies to 'current'
  const auto union_begin = meta_pipeline.PipelineCount();
  std::vector<std::reference_wrapper<Pipeline>> union_pipelines;
  for (idx_t i = 0; i + 1 < children.size(); i++) {
    auto& union_pipeline =
      meta_pipeline.CreateUnionPipeline(current, order_matters);
    union_pipelines.push_back(union_pipeline);
  }
  // continue with the current pipeline
  auto child = children.begin();
  auto previous_build_begin = meta_pipeline.PipelineCount();
  (*child).get().BuildPipelines(current, meta_pipeline);
  bool can_saturate_threads =
    ContainsSink((*child).get()) &&
    (*child).get().CanSaturateThreads(current.GetClientContext());
  for (idx_t i = 1; i < children.size(); i++) {
    auto& previous = (*child).get();
    ++child;
    const auto union_idx = children.size() - i - 1;
    auto& union_pipeline = union_pipelines[union_idx].get();
    std::vector<std::shared_ptr<Pipeline>> dependencies;
    optional_ptr<MetaPipeline> last_child_ptr;
    if (ContainsSink(previous) &&
        previous.CanSaturateThreads(current.GetClientContext())) {
      can_saturate_threads = true;
    }
    if (order_matters || can_saturate_threads) {
      // we add dependencies if order matters: union_pipeline comes after all
      // pipelines created by building current
      auto dependency_type = order_matters
                               ? PipelineDependencyType::REQUIRED
                               : PipelineDependencyType::OPTIONAL_DEPENDENCY;
      optional_idx previous_union;
      if (i > 1) {
        previous_union = union_begin + union_idx + 1;
      }
      dependencies = meta_pipeline.AddDependenciesFrom(
        union_pipeline, previous_union, previous_build_begin, dependency_type);
      // we also add dependencies if the LHS child can saturate all available
      // threads in that case, we recursively make all RHS children depend on
      // the LHS. This prevents breadth-first plan evaluation
      if (can_saturate_threads) {
        last_child_ptr = meta_pipeline.GetLastChild();
      }
    }
    // Assign proper batch index to the union pipeline
    meta_pipeline.AssignNextBatchIndex(union_pipeline);
    // build the union pipeline
    previous_build_begin = meta_pipeline.PipelineCount();
    (*child).get().BuildPipelines(union_pipeline, meta_pipeline);

    if (last_child_ptr) {
      // the pointer was set, set up the dependencies
      meta_pipeline.AddRecursiveDependencies(dependencies, *last_child_ptr);
    }
  }
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
PhysicalUnion::GetSources() const {
  std::vector<std::reference_wrapper<const PhysicalOperator>> result;
  for (auto& child : children) {
    auto child_sources = child.get().GetSources();
    result.insert(result.end(), child_sources.begin(), child_sources.end());
  }
  return result;
}

}  // namespace duckdb
