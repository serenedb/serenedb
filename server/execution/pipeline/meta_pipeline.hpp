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

#include "iresearch/utils/containers/reference_map.hpp"
#include "server/execution/operator.hpp"
#include "server/execution/pipeline/pipeline.hpp"

namespace duckdb {

enum class MetaPipelineType : uint8_t {
  REGULAR = 0,     //! The shared sink is regular
  JOIN_BUILD = 1,  //! The shared sink is a join build
};

enum class MetaPipelineDependencyMode : uint8_t {
  ADD_DEPENDENCY,
  NO_DEPENDENCY,
};
enum class RecursiveDependencyMode : uint8_t {
  RESPECT_PARALLELISM,
  FORCE,
};
enum class DataflowDependencyMode : uint8_t {
  INCLUDE,
  SKIP_CONFLICTING,
};

//! MetaPipeline represents a set of pipelines that all have the same sink
class MetaPipeline : public std::enable_shared_from_this<MetaPipeline> {
  //! We follow these rules when building:
  //! 1. For joins, build out the blocking side before going down the probe side
  //!     - The current streaming pipeline will have a dependency on it
  //!     (dependency across MetaPipelines)
  //!     - Unions of this streaming pipeline will automatically inherit this
  //!     dependency
  //! 2. Build child pipelines last (e.g., Hash Join becomes source after probe
  //! is done: scan HT for FULL OUTER JOIN)
  //!     - 'last' means after building out all other pipelines associated with
  //!     this operator
  //!     - The child pipeline automatically has dependencies (within this
  //!     MetaPipeline) on:
  //!         * The 'current' streaming pipeline
  //!         * And all pipelines that were added to the MetaPipeline after
  //!         'current'
 public:
  //! Create a MetaPipeline with the given sink
  MetaPipeline(Executor& executor, PipelineBuildState& state,
               optional_ptr<PhysicalOperator> sink,
               MetaPipelineType type = MetaPipelineType::REGULAR);

 public:
  //! Get the Executor for this MetaPipeline
  Executor& GetExecutor() const { return executor; }
  //! Get the PipelineBuildState for this MetaPipeline
  PipelineBuildState& GetState() const { return state; }
  //! Get the sink operator for this MetaPipeline
  optional_ptr<PhysicalOperator> GetSink() const { return sink; }
  //! Get the parent pipeline
  optional_ptr<Pipeline> GetParent() const { return parent; }

  //! Get the initial pipeline of this MetaPipeline
  std::shared_ptr<Pipeline>& GetBasePipeline() { return pipelines[0]; }
  //! Get the pipelines of this MetaPipeline
  void GetPipelines(std::vector<std::shared_ptr<Pipeline>>& result,
                    bool recursive);
  //! Get the MetaPipeline children of this MetaPipeline
  void GetMetaPipelines(std::vector<std::shared_ptr<MetaPipeline>>& result,
                        bool recursive, bool skip);
  //! Recursively gets the last child added
  MetaPipeline& GetLastChild();
  //! Remove the optional dependency of 'pipeline' on 'dependency', returns
  //! whether one was removed
  static bool RemoveOptionalDependency(Pipeline& pipeline,
                                       Pipeline& dependency) {
    return pipeline.RemoveOptionalIntraDependency(dependency);
  }
  //! Register an optional dependency of 'pipeline' on 'dependency'
  static void AddOptionalDependency(Pipeline& pipeline, Pipeline& dependency);
  //! Whether the sink of this pipeline is a join build
  MetaPipelineType Type() const { return type; }
  //! Whether this MetaPipeline has a recursive CTE
  bool HasRecursiveCTE() const { return recursive_cte; }
  //! Set the flag that this MetaPipeline is a recursive CTE pipeline
  void SetRecursiveCTE() { recursive_cte = true; }
  //! Assign a batch index to the given pipeline
  void AssignNextBatchIndex(Pipeline& pipeline);
  //! Let 'dependant' depend on all pipeline that were created since 'start',
  //! where 'including' determines whether 'start' is added to the dependencies
  std::vector<std::shared_ptr<Pipeline>> AddDependenciesFrom(
    Pipeline& dependant, const Pipeline& start, bool including,
    PipelineDependencyType dependency_type = PipelineDependencyType::REQUIRED);
  idx_t PipelineCount() const { return pipelines.size(); }
  std::vector<std::shared_ptr<Pipeline>> AddDependenciesFrom(
    Pipeline& dependant, optional_idx previous_idx, idx_t begin,
    PipelineDependencyType dependency_type);
  //! Recursively makes all children of this MetaPipeline depend on the given
  //! Pipeline. Force dependencies when ordering is mandatory, rather than using
  //! the pipeline/thread-count heuristic.
  void AddRecursiveDependencies(
    std::span<const std::shared_ptr<Pipeline>> new_dependencies,
    const MetaPipeline& last_child,
    RecursiveDependencyMode dependency_mode =
      RecursiveDependencyMode::RESPECT_PARALLELISM,
    DataflowDependencyMode dataflow_mode = DataflowDependencyMode::INCLUDE);
  //! Make sure that the given pipeline has its own PipelineFinishEvent (e.g.,
  //! for IEJoin - double Finalize)
  void AddFinishEvent(Pipeline& pipeline);
  //! Whether the pipeline needs its own PipelineFinishEvent
  bool HasFinishEvent(Pipeline& pipeline) const {
    return finish_pipelines.find(pipeline) != finish_pipelines.end();
  }
  //! Whether this pipeline is part of a PipelineFinishEvent
  optional_ptr<Pipeline> GetFinishGroup(Pipeline& pipeline) const;

 public:
  //! Build the MetaPipeline with 'op' as the first operator (excl. the shared
  //! sink)
  void Build(PhysicalOperator& op);
  //! Ready all the pipelines (recursively)
  void Ready() const;

  //! Create an empty pipeline within this MetaPipeline
  Pipeline& CreatePipeline();
  //! Create a union pipeline (clone of 'current')
  Pipeline& CreateUnionPipeline(Pipeline& current, bool order_matters);
  //! Create a child pipeline op 'current' starting at 'op',
  //! where 'last_pipeline' is the last pipeline added before building out
  //! 'current'
  void CreateChildPipeline(Pipeline& current, PhysicalOperator& op,
                           Pipeline& last_pipeline);
  //! Create a MetaPipeline child that 'current' depends on
  MetaPipeline& CreateChildMetaPipeline(
    Pipeline& current, PhysicalOperator& op,
    MetaPipelineType type = MetaPipelineType::REGULAR,
    MetaPipelineDependencyMode dependency_mode =
      MetaPipelineDependencyMode::ADD_DEPENDENCY);

 private:
  //! Register that 'dependency' must have run before 'dependant' can start.
  //! Both pipelines belong to this MetaPipeline, or to one of its descendants
  static void AddPipelineDependency(
    Pipeline& dependant, Pipeline& dependency,
    PipelineDependencyType type = PipelineDependencyType::REQUIRED) {
    dependant.AddIntraDependency(dependency, type);
  }

 private:
  //! The executor for all MetaPipelines in the query plan
  Executor& executor;
  //! The PipelineBuildState for all MetaPipelines in the query plan
  PipelineBuildState& state;
  //! Parent pipeline (optional)
  optional_ptr<Pipeline> parent;
  //! The sink of all pipelines within this MetaPipeline
  optional_ptr<PhysicalOperator> sink;
  //! The type of this MetaPipeline (regular, join build)
  MetaPipelineType type;
  //! Whether this MetaPipeline is a the recursive pipeline of a recursive CTE
  bool recursive_cte{false};
  //! All pipelines with a different source, but the same sink
  std::vector<std::shared_ptr<Pipeline>> pipelines;
  //! Other MetaPipelines that this MetaPipeline depends on
  std::vector<std::shared_ptr<MetaPipeline>> children;
  //! Next batch index
  idx_t next_batch_index{0};
  //! Pipelines (other than the base pipeline) that need their own
  //! PipelineFinishEvent (e.g., for IEJoin)
  reference_set_t<Pipeline> finish_pipelines;
  //! Mapping from pipeline (e.g., child or union) to finish pipeline
  reference_map_t<Pipeline, Pipeline*> finish_map;
};

}  // namespace duckdb
