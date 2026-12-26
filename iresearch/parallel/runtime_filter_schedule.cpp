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

#include <absl/algorithm/container.h>

#include "iresearch/execution/operator/join/physical_comparison_join.hpp"
#include "iresearch/execution/operator/scan/physical_table_scan.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/parallel/pipeline_schedule.hpp"
#include "iresearch/storage/storage_info.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static optional_ptr<PhysicalComparisonJoin> RuntimeFilterProducer(
  Pipeline& pipeline) {
  auto sink = pipeline.GetSink();
  if (!sink) {
    return nullptr;
  }
  switch (sink->type) {
    case PhysicalOperatorType::HASH_JOIN:
    case PhysicalOperatorType::NESTED_LOOP_JOIN:
    case PhysicalOperatorType::PIECEWISE_MERGE_JOIN: {
      auto& join = downCast<PhysicalComparisonJoin>(*sink);
      return join.filter_pushdown && !join.filter_pushdown->probe_info.empty()
               ? &join
               : nullptr;
    }
    default:
      return nullptr;
  }
}

static bool IsSmallBuild(const PhysicalOperator& op) {
  // Membership joins do not expand the probe side.
  bool membership_join = false;
  if (op.type == PhysicalOperatorType::HASH_JOIN) {
    const auto join_type = downCast<PhysicalComparisonJoin>(op).join_type;
    membership_join = join_type == JoinType::MARK ||
                      join_type == JoinType::SEMI ||
                      join_type == JoinType::ANTI;
  }
  if (op.estimated_cardinality > DEFAULT_ROW_GROUP_SIZE ||
      (op.IsSink() && !membership_join)) {
    return false;
  }
  for (auto& child : op.children) {
    if (!IsSmallBuild(child.get())) {
      return false;
    }
  }
  return true;
}

static bool HasJoinSink(Pipeline& pipeline) {
  auto sink = pipeline.GetSink();
  if (!sink) {
    return false;
  }
  switch (sink->type) {
    case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
    case PhysicalOperatorType::NESTED_LOOP_JOIN:
    case PhysicalOperatorType::HASH_JOIN:
    case PhysicalOperatorType::CROSS_PRODUCT:
    case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
    case PhysicalOperatorType::IE_JOIN:
    case PhysicalOperatorType::LEFT_DELIM_JOIN:
    case PhysicalOperatorType::RIGHT_DELIM_JOIN:
    case PhysicalOperatorType::POSITIONAL_JOIN:
    case PhysicalOperatorType::ASOF_JOIN:
    case PhysicalOperatorType::RECURSIVE_KEY_JOIN:
      return true;
    default:
      return false;
  }
}

static std::vector<bool> CollectJoinBuildStages(
  const PipelineSchedule& schedule) {
  std::vector<bool> build_stages(schedule.stages.size(), false);
  std::vector<idx_t> pending;
  for (idx_t stage_idx = 0; stage_idx < schedule.stages.size(); stage_idx++) {
    auto& stage = schedule.stages[stage_idx];
    if (stage.type == PipelineScheduleStageType::COMPLETE &&
        HasJoinSink(*stage.pipeline)) {
      pending.push_back(stage_idx);
    }
  }
  while (!pending.empty()) {
    auto stage_idx = pending.back();
    pending.pop_back();
    if (build_stages[stage_idx]) {
      continue;
    }
    build_stages[stage_idx] = true;
    for (auto dependency : schedule.stages[stage_idx].dependencies) {
      pending.push_back(dependency);
    }
  }
  return build_stages;
}

class RuntimeFilterEdges {
 public:
  explicit RuntimeFilterEdges(PipelineSchedule& schedule)
    : schedule(schedule), visited(schedule.stages.size()) {}

  void Add(idx_t dependent, idx_t dependency) {
    auto& dependencies = schedule.stages[dependent].dependencies;
    if (dependent != dependency &&
        !absl::c_linear_search(dependencies, dependency) &&
        !WaitsFor(dependency, dependent)) {
      dependencies.push_back(dependency);
    }
  }

 private:
  bool WaitsFor(idx_t dependent, idx_t dependency) {
    visited.assign(visited.size(), false);
    pending.assign(1, dependent);
    while (!pending.empty()) {
      auto current = pending.back();
      pending.pop_back();
      if (current == dependency) {
        return true;
      }
      if (visited[current]) {
        continue;
      }
      visited[current] = true;
      pending.append_range(schedule.stages[current].dependencies);
      // Streaming consumers can wait for producer rows despite depending only
      // on initialization.
      pending.append_range(schedule.stages[current].analysis_dependencies);
    }
    return false;
  }

  PipelineSchedule& schedule;
  std::vector<bool> visited;
  std::vector<idx_t> pending;
};

void AddRuntimeFilterDependencies(PipelineSchedule& schedule) {
  reference_map_t<PhysicalComparisonJoin, std::vector<idx_t>> publications;
  std::vector<std::reference_wrapper<PhysicalComparisonJoin>> producers;
  for (idx_t stage_idx = 0; stage_idx < schedule.stages.size(); stage_idx++) {
    auto& stage = schedule.stages[stage_idx];
    if (stage.type != PipelineScheduleStageType::COMPLETE) {
      continue;
    }
    auto producer = RuntimeFilterProducer(*stage.pipeline);
    if (producer) {
      auto& stages = publications[*producer];
      if (stages.empty()) {
        producers.push_back(*producer);
      }
      stages.push_back(stage_idx);
    }
  }
  if (publications.empty()) {
    return;
  }

  const auto join_build_stages = CollectJoinBuildStages(schedule);
  struct FilterSource {
    idx_t stage_idx;
    bool small_build_only;
  };
  reference_map_t<DynamicTableFilterSet, std::vector<FilterSource>> sources;
  for (idx_t stage_idx = 0; stage_idx < schedule.stages.size(); stage_idx++) {
    auto& stage = schedule.stages[stage_idx];
    auto& pipeline = *stage.pipeline;
    auto source = pipeline.GetSource();
    if (stage.type != PipelineScheduleStageType::EXECUTE || !source ||
        source->type != PhysicalOperatorType::TABLE_SCAN ||
        pipeline.HasSourceState() || pipeline.IsExternalInput()) {
      continue;
    }
    auto& scan = downCast<PhysicalTableScan>(*source);
    if (!scan.dynamic_filters ||
        scan.function.global_initialization ==
          TableFunctionInitialization::INITIALIZE_ON_SCHEDULE) {
      continue;
    }
    const auto small_build_only =
      join_build_stages[stage_idx] ||
      (scan.table_filters && (scan.table_filters->HasFilters() ||
                              scan.table_filters->HasMultiColumnFilters()));
    sources[*scan.dynamic_filters].push_back({stage_idx, small_build_only});
    for (auto& filters : scan.dynamic_filters->GetDisjunctionFilters()) {
      sources[filters.get()].push_back({stage_idx, false});
    }
  }

  RuntimeFilterEdges edges(schedule);
  for (auto& producer_ref : producers) {
    auto& producer = producer_ref.get();
    auto& publication = publications[producer];
    auto build_estimate = producer.children[1].get().estimated_cardinality;
    auto probe_estimate = producer.children[0].get().estimated_cardinality;
    const auto small_build = IsSmallBuild(producer.children[1].get());
    for (auto& target : producer.filter_pushdown->probe_info) {
      auto source = sources.find(*target.dynamic_filters);
      if (publication.size() != 1 || source == sources.end() ||
          build_estimate >=
            std::max(probe_estimate, target.estimated_scan_cardinality)) {
        continue;
      }
      for (auto& filter_source : source->second) {
        // A small aggregate or join result can still require expensive inputs.
        if (filter_source.small_build_only && !small_build) {
          continue;
        }
        edges.Add(filter_source.stage_idx, publication[0]);
      }
    }
  }
}

void ScheduleRuntimeFilters(PipelineSchedule& schedule) {
  for (auto& stage : schedule.stages) {
    auto producer = stage.type == PipelineScheduleStageType::COMPLETE
                      ? RuntimeFilterProducer(*stage.pipeline)
                      : nullptr;
    if (!producer) {
      continue;
    }
    // Clear previous executions before any scan can take its filter snapshot.
    for (auto& target : producer->filter_pushdown->probe_info) {
      target.dynamic_filters->ClearFilters(*producer);
    }
  }
  AddRuntimeFilterDependencies(schedule);
}

}  // namespace duckdb
