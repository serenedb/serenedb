#include "iresearch/execution/operator/set/physical_recursive_cte_state.hpp"
#include "iresearch/execution/operator/set/physical_recursive_cte_union_state.hpp"

#include "iresearch/execution/operator/filter/physical_filter.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/operator/scan/physical_column_data_scan.hpp"
#include "iresearch/optimizer/expression_heuristics.hpp"
#include "iresearch/parallel/meta_pipeline.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/parallel/pipeline_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

#include <absl/algorithm/container.h>

#include <bit>

namespace duckdb {

// Recursive iterations often produce small batches. Aim for about half a vector of input per worker
// before increasing parallelism so scheduler overhead stays low on narrow recursive workloads.
static constexpr const idx_t RECURSIVE_ROWS_PER_THREAD = STANDARD_VECTOR_SIZE / 2;

static idx_t GetRecursiveWorkUnits(const RecursiveCTEState &state, idx_t direct_probe_work_units) {
	auto &op = state.GetOperator();
	auto &references = op.recursive_references;
	idx_t work_units = 0;
	if (op.working_table && references.frontier_scans > 0) {
		work_units += state.CurrentInputTable().ChunkCount() * references.FrontierReads();
	}
	if (op.recurring_table && references.recurring_scans > 0) {
		work_units += state.RecurringStateChunks() * references.recurring_scans;
	}
	// Direct probes consume their visible input without scanning the frozen recurring state. Recursive probe inputs
	// are counted above, while independent probe inputs contribute their estimated chunks.
	work_units = std::max(work_units, direct_probe_work_units);
	return std::max<idx_t>(work_units, 1);
}

static idx_t GetRecursiveInputRows(const RecursiveCTEState &state) {
	auto &op = state.GetOperator();
	auto &references = op.recursive_references;
	idx_t recursive_rows = 0;
	if (op.working_table && references.frontier_scans > 0) {
		recursive_rows += state.CurrentInputTable().Count() * references.FrontierReads();
	}
	if (op.recurring_table && references.recurring_scans > 0) {
		recursive_rows += state.RecurringStateRows() * references.recurring_scans;
	}
	return recursive_rows;
}

static idx_t GetRecursiveRowLimit(idx_t input_rows) {
	return std::max<idx_t>((input_rows + RECURSIVE_ROWS_PER_THREAD - 1) / RECURSIVE_ROWS_PER_THREAD, 1);
}

static RecursiveCTEParallelism GetRecursiveParallelism(const RecursiveCTEState &state, idx_t work_units,
                                                       idx_t row_limit, idx_t configured_threads,
                                                       const RecursiveCTEPipelineSchedulePlan &schedule_plan) {
	D_ASSERT(work_units > 1);
	D_ASSERT(row_limit > 1);
	D_ASSERT(schedule_plan.execute_pipeline_count > 0);
	auto &op = state.GetOperator();
	const auto worker_count = std::min({row_limit, work_units, configured_threads});
	if (worker_count <= 1) {
		return RecursiveCTEParallelism(1);
	}
	if (!op.UsingKey() && op.UnionAll() && worker_count > 1) {
		// Ordinary UNION ALL needs enough work to amortize every scheduled pipeline and private-output combine.
		auto estimated_work_units = work_units;
		if (op.working_table && schedule_plan.cte_scan_pipeline_count > 0) {
			// A materialized CTE can fan one recursive frontier out into several scans. Count those scans as
			// scheduled work instead of treating all of their pipelines as pure scheduling overhead.
			estimated_work_units += state.CurrentInputTable().ChunkCount() * schedule_plan.cte_scan_pipeline_count;
		}
		D_ASSERT(schedule_plan.execute_pipeline_count >= schedule_plan.cte_scan_pipeline_count);
		// The scan pipelines contribute the fan-out work above, so only the remaining pipelines are fixed overhead.
		const auto fixed_pipeline_count = schedule_plan.execute_pipeline_count - schedule_plan.cte_scan_pipeline_count;
		const auto minimum_work_units_per_worker = std::max<idx_t>(fixed_pipeline_count, 2);
		const auto amortized_frontier_workers =
		    std::max<idx_t>(std::min(worker_count, estimated_work_units / minimum_work_units_per_worker), 1);
		// Source tasks can expose work that is not represented by recursive frontier chunks.
		const auto source_task_workers = schedule_plan.has_source_tasks ? worker_count : amortized_frontier_workers;
		return RecursiveCTEParallelism(amortized_frontier_workers, source_task_workers);
	}
	return RecursiveCTEParallelism(worker_count);
}

void PhysicalRecursiveCTE::StartRecursiveEpoch(ExecutionContext &context,
                                               const RecursiveCTEPipelineSchedulePlan &schedule_plan,
                                               const RecursiveSchedulingContext &scheduling_context,
                                               const InterruptState &interrupt_state) const {
	auto &gstate = sink_state->Cast<RecursiveCTEState>();
	auto &scheduler = gstate.GetScheduler();
	auto &progress = gstate.GetEpochProgress();
	const auto allow_reuse = gstate.AllowsExecutorReuse();
	if (scheduling_context.metrics && gstate.HasMaterializedInvariantPipelines()) {
		RecordInvariantRetentionReuse(gstate.GetMetrics(), invariant_meta_pipelines);
	}

	progress.configured_threads = TaskScheduler::QueryThreads(context.client);
	progress.scheduler_input_rows = GetRecursiveInputRows(gstate);
	const auto direct_probe_work_units = recursive_references.direct_probe_work_units;
	const auto row_limit = std::max(GetRecursiveRowLimit(progress.scheduler_input_rows), direct_probe_work_units);
	idx_t work_units = 1;
	RecursiveCTEParallelism parallelism(1);
	if (row_limit > 1) {
		work_units = GetRecursiveWorkUnits(gstate, direct_probe_work_units);
		if (work_units > 1) {
			parallelism =
			    GetRecursiveParallelism(gstate, work_units, row_limit, progress.configured_threads, schedule_plan);
		}
	}

	ResetRecursiveSinks(schedule_plan, parallelism, progress.configured_threads);
	for (auto &op : schedule_plan.invalidate_operators) {
		Pipeline::InvalidateOperatorStateForReschedule(context.client, op.get());
	}
	ConfigureInvariantRecursiveBuildReuse(invariant_meta_pipelines, allow_reuse && !invariant_meta_pipelines.empty());

	if (!allow_reuse) {
		scheduler.ClearExecutors();
	}
	if (!scheduler.HasExecutorEntries()) {
		for (auto &pipeline : schedule_plan.pipelines) {
			scheduler.PrepareExecutorEntry(pipeline.get());
		}
	}

	if (scheduling_context.metrics) {
		const auto &frontier = static_cast<const RecursiveCTEState &>(gstate).CurrentInputTable();
		progress.frontier_rows = frontier.Count();
		progress.frontier_chunks = frontier.ChunkCount();
		progress.frontier_storage_bytes = frontier.SizeInBytes();
		progress.frontier_allocation_bytes = frontier.AllocationSize();
		progress.epoch_task_start = gstate.GetMetrics().TaskCount();
		progress.epoch_start = TimePoint::Tick();
	}

	progress.max_worker_count = parallelism.MaxWorkerCount();
	if (mode == RecursiveCTEMode::UNION_ALL) {
		auto &union_state = gstate.Cast<RecursiveCTEUnionState>();
		const auto source_tasks_write_recursive_output = parallelism.frontier_worker_count == 1 &&
		                                                 parallelism.source_task_worker_count > 1 &&
		                                                 schedule_plan.source_tasks_write_recursive_output;
		// Materialized fan-out already provides pipeline concurrency; private output multiplies collections per scan.
		const auto has_materialized_fanout = schedule_plan.cte_scan_pipeline_count > 1;
		union_state.SetUseLocalUnionAllOutput(source_tasks_write_recursive_output ||
		                                      (parallelism.frontier_worker_count > 1 && !has_materialized_fanout &&
		                                       work_units / parallelism.frontier_worker_count >= 2));
		if (!union_state.UsesLocalUnionAllOutput()) {
			union_state.InitializeSharedOutputAppend();
		}
	} else if (mode == RecursiveCTEMode::UNION && progress.max_worker_count > 1) {
		const auto partition_count = std::min<idx_t>(std::bit_ceil(progress.max_worker_count), 4);
		gstate.Cast<RecursiveCTEUnionState>().PromoteDistinctState(context.client, partition_count);
	}

	progress.inline_execution = allow_reuse && parallelism.IsInline();
	progress.active = true;
	if (progress.inline_execution) {
		for (auto &pipeline : schedule_plan.initialize_on_schedule_pipelines) {
			pipeline.get().ResetSource(true);
		}
		scheduler.InitializeInlinePlan(schedule_plan);
	} else {
		progress.wake_event = std::make_shared<RecursiveCTEWakeEvent>(scheduling_context.executor, interrupt_state);
		ScheduleRecursivePlan(schedule_plan, scheduling_context, progress, parallelism);
	}
}

void PhysicalRecursiveCTE::FinishRecursiveEpoch() const {
	auto &gstate = sink_state->Cast<RecursiveCTEState>();
	auto &metrics = gstate.GetMetrics();
	auto &progress = gstate.GetEpochProgress();
	if (metrics.Enabled()) {
		const auto elapsed_us = NumericCast<idx_t>(progress.epoch_start.ElapsedMicros());
		metrics.RecordEpoch(progress.max_worker_count, elapsed_us, progress.frontier_rows, progress.frontier_chunks,
		                    progress.scheduler_input_rows);
		gstate.GetEpochMetrics().Record(progress.frontier_rows, progress.max_worker_count,
		                                metrics.TaskCount() - progress.epoch_task_start, elapsed_us,
		                                progress.frontier_storage_bytes, progress.frontier_allocation_bytes);
	}
	if (gstate.AllowsExecutorReuse() && !invariant_meta_pipelines.empty() &&
	    InvariantRecursiveBuildsRemainReusable(invariant_meta_pipelines)) {
		if (metrics.Enabled() && !gstate.HasMaterializedInvariantPipelines()) {
			RecordInvariantRetentionTransition(metrics, invariant_meta_pipelines);
		}
		gstate.MarkInvariantPipelinesMaterialized();
	}
	progress.Reset();
}

RecursiveEpochResult PhysicalRecursiveCTE::ExecuteRecursivePipelines(ExecutionContext &context,
                                                                     const InterruptState &interrupt_state) const {
	if (!recursive_meta_pipeline) {
		throw InternalException("Missing meta pipeline for recursive CTE");
	}
	D_ASSERT(recursive_meta_pipeline->HasRecursiveCTE());

	// The generic executor path would rebuild the recursive event graph and allocate fresh
	// PipelineExecutors/tasks every iteration. Recursive execution keeps the already-built recursive
	// MetaPipeline, resets only the state that must change, optionally skips invariant build pipelines
	// after they have been materialized once, and then picks between:
	// - a cached inline dependency plan when the iteration is effectively single-threaded
	// - a custom recursive Event graph when the iteration still benefits from parallel execution
	auto &gstate = sink_state->Cast<RecursiveCTEState>();
	auto &executor = recursive_meta_pipeline->GetExecutor();
	auto &progress = gstate.GetEpochProgress();
	const auto collect_metrics = gstate.GetMetrics().Enabled();
	const RecursiveSchedulingContext scheduling_context {executor, gstate.GetScheduler(),
	                                                     collect_metrics ? &gstate.GetMetrics() : nullptr,
	                                                     collect_metrics ? &gstate.GetEpochMetrics() : nullptr};

	const auto &schedule_plan =
	    gstate.HasMaterializedInvariantPipelines() ? invariant_recursive_schedule_plan : recursive_schedule_plan;
	if (!schedule_plan) {
		throw InternalException("Missing recursive pipeline schedule");
	}

	if (!progress.active) {
		StartRecursiveEpoch(context, *schedule_plan, scheduling_context, interrupt_state);
	} else if (executor.HasError()) {
		executor.ThrowException();
	}
	const auto complete = progress.inline_execution
	                          ? DriveRecursiveInlinePlan(scheduling_context, progress, *schedule_plan, interrupt_state)
	                          : !progress.wake_event->Arm();
	if (!complete) {
		return RecursiveEpochResult::BLOCKED;
	}
	FinishRecursiveEpoch();
	return RecursiveEpochResult::COMPLETE;
}

//===--------------------------------------------------------------------===//
// Pipeline Construction
//===--------------------------------------------------------------------===//

static void CountRecursiveReferencesInternal(const PhysicalOperator &op, TableIndex cte_index,
                                             RecursiveCTEReferenceInfo &references,
                                             reference_set_t<const PhysicalOperator> &visited) {
	if (!visited.insert(op).second) {
		return;
	}
	CountDirectRecursiveReferences(op, cte_index, references);
	for (auto child : op.GetChildren()) {
		CountRecursiveReferencesInternal(child.get(), cte_index, references, visited);
	}
}

static void CountFilteredFrontierScans(const PhysicalOperator &op, TableIndex cte_index, bool filtered,
                                       RecursiveCTEReferenceInfo &references) {
	const auto is_expensive = [](const std::unique_ptr<Expression> &expr) {
		return ExpressionHeuristics::Cost(*expr) >= ExpressionHeuristics::EXPENSIVE;
	};
	switch (op.type) {
	case PhysicalOperatorType::FILTER:
		if (is_expensive(op.Cast<PhysicalFilter>().expression)) {
			return;
		}
		filtered = true;
		break;
	case PhysicalOperatorType::PROJECTION:
		if (absl::c_any_of(op.Cast<PhysicalProjection>().select_list, is_expensive)) {
			return;
		}
		break;
	case PhysicalOperatorType::UNION:
		break;
	case PhysicalOperatorType::RECURSIVE_CTE_SCAN:
		if (filtered && op.Cast<PhysicalColumnDataScan>().cte_index == cte_index) {
			references.filtered_frontier_scans++;
		}
		return;
	default:
		return;
	}
	for (auto child : op.GetChildren()) {
		CountFilteredFrontierScans(child.get(), cte_index, filtered, references);
	}
}

static RecursiveCTEReferenceInfo CountRecursiveReferences(const PhysicalOperator &op, TableIndex cte_index) {
	reference_set_t<const PhysicalOperator> visited;
	RecursiveCTEReferenceInfo result;
	CountRecursiveReferencesInternal(op, cte_index, result, visited);
	CountFilteredFrontierScans(op, cte_index, false, result);
	return result;
}

void PhysicalRecursiveCTE::ClearExecutorPool() {
	decltype(shared_executor_pool->executors) unused;
	const absl::MutexLock guard(shared_executor_pool->lock);
	unused.swap(shared_executor_pool->executors);
}

void PhysicalRecursiveCTE::BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) {
	op_state.reset();
	sink_state.reset();
	recursive_schedule_plan.reset();
	invariant_recursive_schedule_plan.reset();
	recursive_meta_pipeline.reset();
	ClearExecutorPool();
	recursive_references = RecursiveCTEReferenceInfo();
	recursive_scans.clear();
	invariant_meta_pipelines.clear();

	auto &state = meta_pipeline.GetState();
	state.SetPipelineSource(current, *this);
	parallel_source = !UsingKey() && !current.IsOrderDependent();

	auto &executor = meta_pipeline.GetExecutor();
	executor.AddRecursiveCTE(*this);

	// the LHS of the recursive CTE is our initial state
	auto &initial_state_pipeline = meta_pipeline.CreateChildMetaPipeline(current, *this);
	initial_state_pipeline.Build(children[0]);

	// the RHS is the recursive pipeline
	recursive_meta_pipeline = std::make_shared<MetaPipeline>(executor, state, this);
	recursive_meta_pipeline->SetRecursiveCTE();
	recursive_meta_pipeline->Build(children[1]);
	recursive_references = CountRecursiveReferences(children[1], table_index);
	GatherRecursiveScans(children[1], table_index, recursive_scans);

	std::vector<std::shared_ptr<MetaPipeline>> recursive_meta_pipelines;
	recursive_meta_pipeline->GetMetaPipelines(recursive_meta_pipelines, true, false);
	invariant_meta_pipelines =
	    FindInvariantRecursiveMetaPipelines(recursive_meta_pipelines, table_index, non_repeatable_operators);

	recursive_schedule_plan =
	    BuildRecursivePipelineSchedulePlan(recursive_meta_pipelines, invariant_meta_pipelines, *this);
	if (!invariant_meta_pipelines.empty()) {
		std::vector<std::shared_ptr<MetaPipeline>> active_meta_pipelines;
		active_meta_pipelines.reserve(recursive_meta_pipelines.size() - invariant_meta_pipelines.size());
		for (auto &meta_pipeline_entry : recursive_meta_pipelines) {
			if (invariant_meta_pipelines.find(*meta_pipeline_entry) == invariant_meta_pipelines.end()) {
				active_meta_pipelines.push_back(meta_pipeline_entry);
			}
		}
		invariant_recursive_schedule_plan =
		    BuildRecursivePipelineSchedulePlan(active_meta_pipelines, invariant_meta_pipelines, *this);
	}

	std::vector<std::reference_wrapper<const PhysicalOperator>> cte_scans;
	GatherCTEScans(children[1], cte_scans);
	for (auto scan : cte_scans) {
		auto entry = state.cte_dependencies.find(scan);
		if (entry == state.cte_dependencies.end()) {
			continue;
		}
		// this chunk scan introduces a dependency to the current pipeline
		// namely a dependency on the CTE pipeline to finish
		auto cte_dependency = entry->second.get().shared_from_this();
		current.AddDependency(cte_dependency);
	}
}

} // namespace duckdb
