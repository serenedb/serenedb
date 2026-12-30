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
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class MetaPipeline;
class Pipeline;

enum class PipelineScheduleStageType : uint8_t {
  INITIALIZE,
  EXECUTE,
  PREPARE_FINISH,
  FINISH,
  COMPLETE,
};
enum class PipelineScheduleMode : uint8_t {
  COMPLETE,
  ACTIVE_SUBSET,
};
enum class PipelineScheduleGraph : uint8_t {
  SCHEDULED,
  WITH_ANALYSIS,
};

struct PipelineScheduleStage {
  PipelineScheduleStage(PipelineScheduleStageType type_p,
                        std::shared_ptr<Pipeline> pipeline_p)
    : type(type_p), pipeline(std::move(pipeline_p)) {}

  PipelineScheduleStageType type;
  std::shared_ptr<Pipeline> pipeline;
  std::vector<idx_t> dependencies;
  std::vector<idx_t> analysis_dependencies;
};

struct PipelineScheduleExternalInputDependency {
  PipelineScheduleExternalInputDependency(idx_t dependent_p,
                                          idx_t dependency_index_p,
                                          Pipeline& consumer_p)
    : dependent(dependent_p),
      dependency_index(dependency_index_p),
      consumer(consumer_p) {}

  idx_t dependent;
  idx_t dependency_index;
  std::reference_wrapper<Pipeline> consumer;
};

struct PipelineScheduleEdge {
  PipelineScheduleEdge(idx_t dependent_p, idx_t dependency_p,
                       optional_ptr<Pipeline> external_input_consumer_p)
    : dependent(dependent_p),
      dependency(dependency_p),
      external_input_consumer(external_input_consumer_p) {}

  idx_t dependent;
  idx_t dependency;
  optional_ptr<Pipeline> external_input_consumer;
};

struct PipelineSchedule {
  std::vector<PipelineScheduleStage> stages;
  std::vector<std::reference_wrapper<Pipeline>>
    initialize_on_schedule_pipelines;
  std::vector<PipelineScheduleExternalInputDependency>
    external_input_dependencies;

  bool HasCycle(
    PipelineScheduleGraph graph = PipelineScheduleGraph::WITH_ANALYSIS) const {
    return !GetCycle(graph).empty();
  }
  std::vector<PipelineScheduleEdge> GetCycle(
    PipelineScheduleGraph graph = PipelineScheduleGraph::WITH_ANALYSIS) const;
};

std::unique_ptr<PipelineSchedule> BuildPipelineSchedule(
  std::span<const std::shared_ptr<MetaPipeline>> meta_pipelines,
  PipelineScheduleMode mode = PipelineScheduleMode::COMPLETE);
void AddRuntimeFilterDependencies(PipelineSchedule& schedule);
void ScheduleRuntimeFilters(PipelineSchedule& schedule);

}  // namespace duckdb
