#include "iresearch/common/sorting/sort.hpp"

#include "iresearch/common/sorting/bounded_rows.hpp"
#include "iresearch/common/sorting/parts_ahead.hpp"
#include "iresearch/common/sorting/row_merge.hpp"
#include "iresearch/common/sorting/row_sorter.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/common/types/batched_data_collection.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

Sort::Sort(ClientContext &context, const std::vector<BoundOrderByNode> &orders,
           const std::vector<LogicalType> &input_types, const std::vector<idx_t> &projection_map)
    : Sort(context, orders, input_types, projection_map, std::nullopt) {
}

Sort::Sort(ClientContext &context, const std::vector<BoundOrderByNode> &orders,
           const std::vector<LogicalType> &input_types, const std::vector<idx_t> &projection_map,
           std::optional<SortTop> top_p)
    : rows(orders, input_types, projection_map, irs::KeyedRows::Texts::Packed), format(context, rows),
      top(std::move(top_p)) {
	order_expressions.reserve(orders.size());
	for (auto &order : orders) {
		order_expressions.push_back(order.expression->Copy());
	}
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class SortGlobalSinkState : public GlobalSinkState {
public:
	SortGlobalSinkState(ClientContext &context, const irs::RowFormat &format) : sorter(context, format) {
	}

	irs::RowSorter sorter;
	std::optional<SortKeyBoundary> boundary;
	//! Keeps the sink progress monotonic
	MonotonicProgress sink_progress;
};

class SortLocalSinkState : public LocalSinkState {
public:
	SortLocalSinkState(ClientContext &context, const std::vector<std::unique_ptr<Expression>> &order_expressions,
	                   const irs::KeyedRows &columns)
	    : executor(context, order_expressions) {
		order_values.Initialize(context, columns.OrderTypes());
		columns.Initialize(BufferAllocator::Get(context), rows);
	}

	struct Bounded {
		Bounded(ClientContext &context, const irs::KeyedRows &columns, idx_t limit, SortKeyBoundary &boundary)
		    : filter(BufferAllocator::Get(context), columns.OrderTypes(), columns.OrderModifiers()),
		      rows(BufferAllocator::Get(context), columns, limit, TaskScheduler::QueryThreads(context), boundary) {
		}

		SortKeyBoundaryFilter filter;
		SelectionVector sel {STANDARD_VECTOR_SIZE};
		irs::BoundedRows rows;
	};

	void SortBounded(irs::RowSorter &sorter) {
		bounded->rows.Take([&](DataChunk &kept) { sorter.Append(*sorted, kept); });
	}

	ExpressionExecutor executor;
	DataChunk order_values;
	DataChunk rows;
	std::optional<Bounded> bounded;
	std::optional<irs::RowSorter::Local> sorted;
};

std::unique_ptr<GlobalSinkState> Sort::GetGlobalSinkState(ClientContext &context) const {
	auto gstate = std::make_unique<SortGlobalSinkState>(context, format);
	if (top) {
		if (top->filter) {
			top->filter->Reset();
		}
		gstate->boundary.emplace(rows.OrderTypes()[0], rows.OrderModifiers()[0], top->filter);
	}
	return gstate;
}

std::unique_ptr<LocalSinkState> Sort::GetLocalSinkState(ExecutionContext &context) const {
	return std::make_unique<SortLocalSinkState>(context.client, order_expressions, rows);
}

SinkResultType Sort::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSinkState>();
	auto &lstate = input.local_state.Cast<SortLocalSinkState>();
	if (chunk.size() == 0) {
		return SinkResultType::NEED_MORE_INPUT;
	}
	if (!lstate.sorted) {
		lstate.sorted.emplace(gstate.sorter);
		if (top) {
			lstate.bounded.emplace(context.client, rows, top->offset + top->limit, *gstate.boundary);
		}
	}
	lstate.order_values.Reset();
	lstate.executor.Execute(chunk, lstate.order_values);
	if (!lstate.bounded) {
		rows.Reference(chunk, lstate.order_values, lstate.rows);
		gstate.sorter.Append(*lstate.sorted, lstate.rows);
		return SinkResultType::NEED_MORE_INPUT;
	}
	auto &bounded = *lstate.bounded;
	if (!bounded.filter.Slice(*gstate.boundary, lstate.order_values, chunk, bounded.sel)) {
		return SinkResultType::NEED_MORE_INPUT;
	}
	rows.Reference(chunk, lstate.order_values, lstate.rows);
	bounded.rows.Add(lstate.rows);
	if (!gstate.sorter.HasRoomFor(bounded.rows.Bytes())) {
		lstate.SortBounded(gstate.sorter);
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType Sort::Combine(ExecutionContext &, OperatorSinkCombineInput &input) const {
	auto &lstate = input.local_state.Cast<SortLocalSinkState>();
	auto &sorter = input.global_state.Cast<SortGlobalSinkState>().sorter;
	if (lstate.bounded) {
		lstate.SortBounded(sorter);
	}
	if (lstate.sorted) {
		sorter.Finish(*lstate.sorted);
	}
	return SinkCombineResultType::FINISHED;
}

SinkFinalizeType Sort::Finalize(ClientContext &context, OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSinkState>();
	if (gstate.sorter.Rows() == 0) {
		return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
	}
	return SinkFinalizeType::READY;
}

ProgressData Sort::GetSinkProgress(ClientContext &, GlobalSinkState &gstate_p,
                                   const ProgressData source_progress) const {
	if (top) {
		return source_progress;
	}
	auto &gstate = gstate_p.Cast<SortGlobalSinkState>();
	return GetSinkProgress(source_progress, gstate.sorter.SortedRows(), gstate.sorter.Rows(), gstate.sink_progress);
}

idx_t Sort::GetSortedCount(GlobalSinkState &gstate) const {
	return gstate.Cast<SortGlobalSinkState>().sorter.SortedRows();
}

ProgressData Sort::GetSinkProgress(const ProgressData &source_progress, idx_t sorted_count, idx_t sunk_count,
                                   MonotonicProgress &monotonic_progress) {
	ProgressData res;
	res.total = source_progress.total;
	res.invalid = source_progress.invalid;
	if (source_progress.total <= 0) {
		return res;
	}
	const auto source_fraction = MinValue<double>(source_progress.done / source_progress.total, 1.0);
	// the total number of tuples is unknown - relate the sorted tuples to the tuples sunk so far
	double sorted_fraction;
	if (sunk_count == 0) {
		// there is nothing to sort if the source finished without producing any tuples
		sorted_fraction = source_fraction >= 1.0 ? 1.0 : 0.0;
	} else {
		sorted_fraction = MinValue<double>(static_cast<double>(sorted_count) / static_cast<double>(sunk_count), 1.0);
	}
	res.done = source_progress.total * source_fraction * (1.0 + sorted_fraction) / 2;
	// the sorted fraction drops when tuples are sunk faster than they are sorted
	return monotonic_progress.Update(res);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class SortGlobalSourceState : public GlobalSourceState {
public:
	SortGlobalSourceState(irs::RowSorter &sorter, idx_t batch_rows, irs::RowRange range)
	    : merging(range.begin >= MinValue<idx_t>(range.end, sorter.Rows()) ? irs::RowSorter::Merging {}
	                                                                       : sorter.StartMerge(batch_rows, range)),
	      total_rows(merging.merge ? merging.merge->Rows() : 0), parts(merging.merge ? merging.merge->Parts() : 0),
	      unfinished_parts(parts) {
	}

	idx_t MaxThreads() override {
		return MaxValue<idx_t>(MinValue<idx_t>(parts, merging.threads), 1);
	}

	bool IsFinished() const {
		return scanned_rows.load(std::memory_order_relaxed) == total_rows;
	}

	void FinishPart() {
		if (unfinished_parts.fetch_sub(1, std::memory_order_acq_rel) == 1) {
			FreeRows();
		}
	}

	void FreeRows() {
		merging.merge.reset();
		merging.memory.reset();
	}

	irs::RowSorter::Merging merging;
	const idx_t total_rows;
	const idx_t parts;
	std::atomic<idx_t> next_part {0};
	std::atomic<idx_t> unfinished_parts;
	std::atomic<idx_t> scanned_rows {0};

	//! Materialized column data (optional)
	std::unique_ptr<BatchedDataCollection> column_data;
};

class SortLocalSourceState : public LocalSourceState {
public:
	explicit SortLocalSourceState(const irs::RowFormat &format) : gatherer(format) {
	}

	irs::RowGatherer gatherer;
	idx_t part = 0;
	std::optional<irs::RowMerge::Scan> scan;
	std::unique_ptr<irs::PartsAhead> ahead;
};

std::unique_ptr<GlobalSourceState> Sort::GetGlobalSourceState(ClientContext &, GlobalSinkState &sink) const {
	return GetBatchedSourceState(sink, optional_idx());
}

std::unique_ptr<GlobalSourceState> Sort::GetBatchedSourceState(GlobalSinkState &sink, optional_idx batch_size) const {
	const bool makes_batches = batch_size.IsValid() && batch_size.GetIndex() <= DEFAULT_ROW_GROUP_SIZE;
	const auto batch_rows = makes_batches ? batch_size.GetIndex() : 0;
	const auto range = top ? irs::RowRange {top->offset, top->offset + top->limit} : irs::RowRange {};
	return std::make_unique<SortGlobalSourceState>(sink.Cast<SortGlobalSinkState>().sorter, batch_rows, range);
}

std::unique_ptr<LocalSourceState> Sort::GetLocalSourceState(ExecutionContext &, GlobalSourceState &) const {
	return std::make_unique<SortLocalSourceState>(format);
}

void Sort::ReadAhead(ClientContext &context, GlobalSourceState &gstate_p, LocalSourceState &lstate) const {
	auto &gstate = gstate_p.Cast<SortGlobalSourceState>();
	const auto &merging = gstate.merging;
	const auto wanted = MinValue(merging.threads, gstate.parts);
	if (wanted < 2) {
		return;
	}
	const auto window = merging.RoomFor(context, wanted * merging.part_bytes) / merging.part_bytes;
	if (window < 2) {
		return;
	}
	lstate.Cast<SortLocalSourceState>().ahead =
	    std::make_unique<irs::PartsAhead>(context, gstate, *merging.merge, format, window);
}

static bool NextRows(SortGlobalSourceState &gstate, SortLocalSourceState &lstate, DataChunk &chunk) {
	while (true) {
		if (!lstate.scan) {
			if (gstate.enough_rows.load(std::memory_order_relaxed)) {
				return false;
			}
			lstate.part = gstate.next_part.fetch_add(1, std::memory_order_relaxed);
			if (lstate.part >= gstate.parts) {
				return false;
			}
			lstate.scan.emplace(*gstate.merging.merge, lstate.part);
		}
		lstate.scan->Forget();
		if (lstate.scan->Next(lstate.gatherer, chunk) != 0) {
			return true;
		}
		lstate.scan.reset();
		gstate.FinishPart();
	}
}

SourceResultType Sort::GetData(ExecutionContext &, DataChunk &chunk, OperatorSourceInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSourceState>();
	auto &lstate = input.local_state.Cast<SortLocalSourceState>();
	auto result = SourceResultType::HAVE_MORE_OUTPUT;
	if (lstate.ahead) {
		result = lstate.ahead->Next(chunk, input.interrupt_state);
		lstate.part = lstate.ahead->Part();
		if (result == SourceResultType::FINISHED) {
			lstate.ahead.reset();
			gstate.FreeRows();
		}
	} else if (!NextRows(gstate, lstate, chunk)) {
		result = SourceResultType::FINISHED;
	}
	gstate.scanned_rows.fetch_add(chunk.size(), std::memory_order_relaxed);
	return result;
}

ProgressData Sort::GetProgress(ClientContext &, GlobalSourceState &gstate_p) const {
	auto &gstate = gstate_p.Cast<SortGlobalSourceState>();
	ProgressData progress;
	progress.done = static_cast<double>(gstate.scanned_rows.load(std::memory_order_relaxed));
	progress.total = static_cast<double>(gstate.total_rows);
	return progress;
}

OperatorPartitionData Sort::GetPartitionData(ExecutionContext &, DataChunk &, GlobalSourceState &,
                                             LocalSourceState &lstate, const OperatorPartitionInfo &) const {
	return OperatorPartitionData(lstate.Cast<SortLocalSourceState>().part);
}

//===--------------------------------------------------------------------===//
// Non-Standard Interface
//===--------------------------------------------------------------------===//
SourceResultType Sort::MaterializeColumnData(ExecutionContext &context, OperatorSourceInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSourceState>();
	const auto &types = rows.OutputTypes();
	DataChunk chunk;
	chunk.Initialize(context.client, types);
	auto local_column_data =
	    std::make_unique<BatchedDataCollection>(context.client, types, ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
	while (true) {
		// Check for interrupts since this could be a long-running task
		context.client.InterruptCheck();
		chunk.Reset();
		if (GetData(context, chunk, input) == SourceResultType::FINISHED) {
			break;
		}
		local_column_data->Append(chunk, input.local_state.Cast<SortLocalSourceState>().part);
	}
	const absl::MutexLock guard {gstate.lock};
	if (!gstate.column_data) {
		gstate.column_data = std::move(local_column_data);
	} else {
		gstate.column_data->Merge(*local_column_data);
	}
	return gstate.IsFinished() ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
}

std::unique_ptr<ColumnDataCollection> Sort::GetColumnData(OperatorSourceInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSourceState>();
	const absl::MutexLock guard {gstate.lock};
	return gstate.column_data->FetchCollection();
}

std::vector<irs::KeyRange> Sort::GetKeyRanges(GlobalSinkState &sink) const {
	return sink.Cast<SortGlobalSinkState>().sorter.Ranges();
}

std::unique_ptr<irs::SortedRows> Sort::GetSortedRows(ClientContext &context, GlobalSinkState &sink,
                                                     std::span<const irs::KeyRange> ranges) const {
	return std::make_unique<irs::SortedRows>(context, format, sink.Cast<SortGlobalSinkState>().sorter, ranges);
}

} // namespace duckdb
