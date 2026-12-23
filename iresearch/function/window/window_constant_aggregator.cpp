#include "iresearch/function/window/window_constant_aggregator.hpp"

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/function/aggregate/aggregate_runs.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/window/window_aggregate_states.hpp"
#include "iresearch/function/window/window_boundaries_state.hpp"
#include "iresearch/function/window/window_shared_expressions.hpp"
#include "iresearch/function/window/window_tree_states.hpp"
#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/utils/math_utils.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <memory>
#include <utility>
#include <vector>

namespace duckdb {

//===--------------------------------------------------------------------===//
// WindowConstantAggregatorGlobalState
//===--------------------------------------------------------------------===//

class WindowConstantAggregatorGlobalState : public WindowAggregatorGlobalState {
public:
	WindowConstantAggregatorGlobalState(ClientContext &client, const WindowConstantAggregator &aggregator,
	                                    idx_t row_count, const ValidityMask &partition_mask);

	void Prepare();
	void Finish();

	WindowAggregateStates &AddHead(idx_t first_row);
	data_ptr_t StateOf(const idx_t partition) {
		return states.GetStatePtr(partition);
	}

	bool Starts(const idx_t row) const {
		return partition_mask.RowIsValidUnsafe(row);
	}
	idx_t StartsBefore(const idx_t row) const {
		const auto unit = row / UNIT_ROWS;
		return starts_before[unit] + CountStarts(unit * UNIT_ROWS, row);
	}
	template <typename OP>
	void VisitPartitions(const idx_t row_idx, const idx_t count, OP &&op) const {
		for (idx_t begin = 0; begin < count;) {
			idx_t n = 1;
			const auto end =
			    WindowBoundariesState::FindNextStart(partition_mask, row_idx + begin + 1, row_idx + count, n);
			op(Starts(row_idx + begin), begin, end - row_idx);
			begin = end - row_idx;
		}
	}

	const Vector &ResultsOf(const idx_t partition) const {
		return results[partition >> results_shift]->values;
	}
	idx_t ResultIndex(const idx_t partition) const {
		return partition & ((idx_t(1) << results_shift) - 1);
	}

private:
	enum Step : uint8_t { COUNT, ALLOCATE, INITIALIZE, COMBINE, FINISH, STEPS };

	static constexpr idx_t UNIT_ROWS = idx_t(1) << 20;
	static constexpr idx_t MIN_FINISHED_ROWS = idx_t(1) << 16;

	struct Head {
		Head(ClientContext &client, const AggregateObject &aggr, const idx_t first_row)
		    : first_row(first_row), states(client, aggr) {
			states.Initialize(1);
		}

		const idx_t first_row;
		WindowAggregateStates states;
	};

	struct Results {
		Results(ClientContext &client, const LogicalType &type, const idx_t count)
		    : arena(BufferAllocator::Get(client)), values(type, count) {
		}

		ArenaAllocator arena;
		Vector values;
	};

	idx_t CountStarts(idx_t begin, idx_t end) const;
	void CombineHeads();
	void FinishResults(idx_t unit);

	const ValidityMask &partition_mask;
	const idx_t row_count;
	SharedSteps steps {STEPS};
	std::vector<idx_t> starts_before;
	idx_t partition_count = 0;
	std::vector<std::unique_ptr<Head>> heads ABSL_GUARDED_BY(lock);
	WindowTreeStates states;
	idx_t results_shift = 0;
	std::vector<std::unique_ptr<Results>> results;
};

WindowConstantAggregatorGlobalState::WindowConstantAggregatorGlobalState(ClientContext &client,
                                                                         const WindowConstantAggregator &aggregator,
                                                                         const idx_t row_count,
                                                                         const ValidityMask &partition_mask)
    : WindowAggregatorGlobalState(client, aggregator, STANDARD_VECTOR_SIZE), partition_mask(partition_mask),
      row_count(row_count), starts_before(irs::math::DivCeil64(row_count, UNIT_ROWS)), states(client, aggr) {
}

idx_t WindowConstantAggregatorGlobalState::CountStarts(const idx_t begin, const idx_t end) const {
	D_ASSERT(begin % ValidityMask::BITS_PER_VALUE == 0);
	idx_t starts = 0;
	auto entry = begin / ValidityMask::BITS_PER_VALUE;
	for (; entry < end / ValidityMask::BITS_PER_VALUE; ++entry) {
		starts += std::popcount(partition_mask.GetValidityEntryUnsafe(entry));
	}
	if (const auto rest = end % ValidityMask::BITS_PER_VALUE) {
		starts += std::popcount(partition_mask.GetValidityEntryUnsafe(entry) & ValidityMask::EntryWithValidBits(rest));
	}
	return starts;
}

void WindowConstantAggregatorGlobalState::Prepare() {
	steps.Run(COUNT, starts_before.size(), [&](const idx_t unit) {
		const auto begin = unit * UNIT_ROWS;
		starts_before[unit] = CountStarts(begin, std::min(begin + UNIT_ROWS, row_count));
	});
	steps.Run(ALLOCATE, 1, [&](idx_t) {
		for (auto &starts : starts_before) {
			starts = std::exchange(partition_count, partition_count + starts);
		}
		states.Allocate(partition_count);
	});
	states.Initialize(steps, INITIALIZE);
}

WindowAggregateStates &WindowConstantAggregatorGlobalState::AddHead(const idx_t first_row) {
	auto head = std::make_unique<Head>(client, aggr, first_row);
	absl::MutexLock guard(lock);
	return heads.emplace_back(std::move(head))->states;
}

void WindowConstantAggregatorGlobalState::Finish() {
	steps.Run(COMBINE, 1, [&](idx_t) { CombineHeads(); });
	steps.Run(FINISH, results.size(), [&](const idx_t unit) { FinishResults(unit); });
}

void WindowConstantAggregatorGlobalState::CombineHeads() {
	absl::MutexLock guard(lock);
	absl::c_sort(heads, [](const auto &lhs, const auto &rhs) { return lhs->first_row < rhs->first_row; });
	for (const auto &head : heads) {
		if (!Starts(head->first_row)) {
			head->states.Combine(StateOf(StartsBefore(head->first_row) - 1));
		}
	}

	const auto units = std::min<idx_t>(4 * TaskScheduler::QueryThreads(client), row_count / MIN_FINISHED_ROWS + 1);
	results_shift = std::min(std::bit_width(partition_count / units), std::countr_zero(idx_t(STANDARD_VECTOR_SIZE)));
	results.resize(((partition_count - 1) >> results_shift) + 1);
}

void WindowConstantAggregatorGlobalState::FinishResults(const idx_t unit) {
	const auto begin = unit << results_shift;
	const auto count = std::min(partition_count - begin, idx_t(1) << results_shift);
	Vector pointers(LogicalType::POINTER, count);
	const auto state_pointers = FlatVector::GetDataMutable<data_ptr_t>(pointers);
	for (idx_t i = 0; i < count; ++i) {
		state_pointers[i] = StateOf(begin + i);
	}
	FlatVector::SetSize(pointers, count_t(count));
	auto finished = std::make_unique<Results>(client, aggregator.result_type, count);
	AggregateFinalizeInputData input(aggr, finished->arena);
	aggr.function.GetStateFinalizeCallback()(pointers, input, finished->values, count, 0);
	results[unit] = std::move(finished);
}

//===--------------------------------------------------------------------===//
// WindowConstantAggregatorLocalState
//===--------------------------------------------------------------------===//
class WindowConstantAggregatorLocalState : public WindowAggregatorLocalState {
public:
	WindowConstantAggregatorLocalState(ExecutionContext &context, const WindowConstantAggregatorGlobalState &gstate);

	void Sink(WindowConstantAggregatorGlobalState &gstate, const DataChunk &rows, idx_t row_idx,
	          optional_ptr<SelectionVector> filter_sel, idx_t filtered);
	void Evaluate(const WindowConstantAggregatorGlobalState &gstate, idx_t row_idx, idx_t count, Vector &result);

private:
	optional_ptr<WindowAggregateStates> head;
	data_ptr_t state = nullptr;
	idx_t partition = DConstants::INVALID_INDEX;
	idx_t next_row = DConstants::INVALID_INDEX;
	DataChunk arguments;
	AggregateRuns runs;
	SelectionVector matches {STANDARD_VECTOR_SIZE};
};

WindowConstantAggregatorLocalState::WindowConstantAggregatorLocalState(
    ExecutionContext &context, const WindowConstantAggregatorGlobalState &gstate)
    : WindowAggregatorLocalState(context) {
	arguments.InitializeEmpty(gstate.aggregator.arg_types);
}

void WindowConstantAggregatorLocalState::Sink(WindowConstantAggregatorGlobalState &gstate, const DataChunk &rows,
                                              const idx_t row_idx, const optional_ptr<SelectionVector> filter_sel,
                                              const idx_t filtered) {
	if (!head) {
		gstate.Prepare();
		partition = gstate.StartsBefore(row_idx) - 1;
		head = gstate.AddHead(row_idx);
		state = head->GetStatePtr(0);
	}

	const auto &child_idx = gstate.aggregator.child_idx;
	for (idx_t c = 0; c < child_idx.size(); ++c) {
		arguments.data[c].Reference(rows.data[child_idx[c]]);
	}
	if (filter_sel) {
		arguments.Slice(*filter_sel, filtered);
	} else {
		arguments.SetChildCardinality(rows.size());
	}

	idx_t kept = 0;
	gstate.VisitPartitions(row_idx, rows.size(), [&](const bool starts, idx_t, const idx_t end) {
		if (starts) {
			state = gstate.StateOf(++partition);
		}
		const auto kept_begin = kept;
		if (filter_sel) {
			while (kept < filtered && filter_sel->get_index(kept) < end) {
				++kept;
			}
		} else {
			kept = end;
		}
		if (kept_begin < kept) {
			runs.Add(kept_begin, state);
		}
	});
	if (kept) {
		AggregateInputData input(gstate.aggr, head->allocator);
		runs.Update(gstate.aggr.function, arguments, input);
	}
}

void WindowConstantAggregatorLocalState::Evaluate(const WindowConstantAggregatorGlobalState &gstate,
                                                  const idx_t row_idx, const idx_t count, Vector &result) {
	if (row_idx != next_row) {
		partition = gstate.StartsBefore(row_idx) - 1;
	}
	next_row = row_idx + count;

	idx_t copied = 0;
	const auto copy = [&](const idx_t end) {
		VectorOperations::Copy(gstate.ResultsOf(partition), result, matches, end, copied, copied);
		copied = end;
	};
	bool is_constant = false;
	gstate.VisitPartitions(row_idx, count, [&](const bool starts, const idx_t begin, const idx_t end) {
		if (starts) {
			if (copied < begin && gstate.ResultIndex(partition + 1) == 0) {
				copy(begin);
			}
			++partition;
		}
		std::fill(matches.data() + begin, matches.data() + end,
		          UnsafeNumericCast<sel_t>(gstate.ResultIndex(partition)));
		is_constant = end - begin == count;
	});
	// Optimize constant result
	if (is_constant) {
		copy(1);
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	} else {
		copy(count);
	}
}

//===--------------------------------------------------------------------===//
// WindowConstantAggregator
//===--------------------------------------------------------------------===//
bool WindowConstantAggregator::CanAggregate(const BoundWindowExpression &wexpr) {
	if (!wexpr.AggregateFunction()) {
		return false;
	}

	// The function must be able to be used as an aggregate
	if (!wexpr.AggregateFunction()->CanAggregate()) {
		return false;
	}

	// window exclusion cannot be handled by constant aggregates
	if (wexpr.WindowExclude() != WindowExcludeMode::NO_OTHER) {
		return false;
	}

	// 	DISTINCT aggregation cannot be handled by constant aggregation
	if (wexpr.Distinct()) {
		return false;
	}

	//	COUNT(*) is already handled efficiently by segment trees.
	if (wexpr.GetChildren().empty()) {
		return false;
	}

	/*
	    The default framing option is RANGE UNBOUNDED PRECEDING, which
	    is the same as RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT
	    ROW; it sets the frame to be all rows from the partition start
	    up through the current row's last peer (a row that the window's
	    ORDER BY clause considers equivalent to the current row; all
	    rows are peers if there is no ORDER BY). In general, UNBOUNDED
	    PRECEDING means that the frame starts with the first row of the
	    partition, and similarly UNBOUNDED FOLLOWING means that the
	    frame ends with the last row of the partition, regardless of
	    RANGE, ROWS or GROUPS mode. In ROWS mode, CURRENT ROW means that
	    the frame starts or ends with the current row; but in RANGE or
	    GROUPS mode it means that the frame starts or ends with the
	    current row's first or last peer in the ORDER BY ordering. The
	    offset PRECEDING and offset FOLLOWING options vary in meaning
	    depending on the frame mode.
	*/
	switch (wexpr.WindowStart()) {
	case WindowBoundary::UNBOUNDED_PRECEDING:
		break;
	case WindowBoundary::CURRENT_ROW_RANGE:
		if (!wexpr.OrderBy().empty()) {
			return false;
		}
		break;
	default:
		return false;
	}

	switch (wexpr.WindowEnd()) {
	case WindowBoundary::UNBOUNDED_FOLLOWING:
		break;
	case WindowBoundary::CURRENT_ROW_RANGE:
		if (!wexpr.OrderBy().empty()) {
			return false;
		}
		break;
	default:
		return false;
	}

	return true;
}

BoundWindowExpression &WindowConstantAggregator::RebindAggregate(ClientContext &context, BoundWindowExpression &wexpr) {
	FunctionBinder::BindSortedAggregate(context, wexpr);

	return wexpr;
}

WindowConstantAggregator::WindowConstantAggregator(BoundWindowExpression &wexpr, WindowSharedExpressions &shared,
                                                   ClientContext &context)
    : WindowAggregator(RebindAggregate(context, wexpr)) {
	// We only need these values for Sink
	for (auto &child : wexpr.GetChildren()) {
		child_idx.emplace_back(shared.RegisterSink(child));
	}
}

std::unique_ptr<GlobalSinkState> WindowConstantAggregator::GetGlobalState(ClientContext &context, idx_t group_count,
                                                                     const ValidityMask &partition_mask) const {
	return std::make_unique<WindowConstantAggregatorGlobalState>(context, *this, group_count, partition_mask);
}

void WindowConstantAggregator::Sink(ExecutionContext &context, DataChunk &sink_chunk, DataChunk &coll_chunk,
                                    idx_t input_idx, optional_ptr<SelectionVector> filter_sel, idx_t filtered,
                                    OperatorSinkInput &sink) {
	auto &gastate = sink.global_state.Cast<WindowConstantAggregatorGlobalState>();
	auto &lastate = sink.local_state.Cast<WindowConstantAggregatorLocalState>();

	lastate.Sink(gastate, sink_chunk, input_idx, filter_sel, filtered);
}

void WindowConstantAggregator::Finalize(ExecutionContext &context, CollectionPtr collection, const FrameStats &stats,
                                        OperatorSinkInput &sink) {
	sink.global_state.Cast<WindowConstantAggregatorGlobalState>().Finish();
}

std::unique_ptr<LocalSinkState> WindowConstantAggregator::GetLocalState(ExecutionContext &context,
                                                                   const GlobalSinkState &gstate) const {
	return std::make_unique<WindowConstantAggregatorLocalState>(context, gstate.Cast<WindowConstantAggregatorGlobalState>());
}

void WindowConstantAggregator::Evaluate(ExecutionContext &context, const DataChunk &bounds, Vector &result, idx_t count,
                                        idx_t row_idx, OperatorSinkInput &sink) const {
	auto &gastate = sink.global_state.Cast<WindowConstantAggregatorGlobalState>();
	auto &lastate = sink.local_state.Cast<WindowConstantAggregatorLocalState>();

	lastate.Evaluate(gastate, row_idx, count, result);
}

} // namespace duckdb
