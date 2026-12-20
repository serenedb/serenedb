#include "iresearch/common/sorting/sort.hpp"

#include "iresearch/common/sorting/row_merge.hpp"
#include "iresearch/common/sorting/row_sorter.hpp"
#include "iresearch/common/types/batched_data_collection.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/main/client_context.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <optional>

namespace duckdb {

Sort::Projection::Projection(const std::vector<LogicalType> &input_types, const std::vector<idx_t> &projection_map)
    : payload_column(input_types.size()) {
	const auto add = [&](idx_t input_column) {
		auto &column = payload_column[input_column];
		if (!column) {
			column = payload.size();
			payload.push_back(input_column);
		}
		output.push_back(*column);
	};
	if (projection_map.empty()) {
		for (idx_t i = 0; i < input_types.size(); i++) {
			add(i);
		}
	} else {
		absl::c_for_each(projection_map, add);
	}
}

std::vector<LogicalType> Sort::Projection::PayloadTypes(const std::vector<LogicalType> &input_types) const {
	std::vector<LogicalType> types;
	types.reserve(payload.size());
	for (const auto input_column : payload) {
		types.push_back(input_types[input_column]);
	}
	return types;
}

Sort::Sort(ClientContext &client_context_p, const std::vector<BoundOrderByNode> &orders,
           const std::vector<LogicalType> &input_types, const std::vector<idx_t> &projection_map)
    : client_context(client_context_p), projection(input_types, projection_map),
      rows(orders, projection.PayloadTypes(input_types),
           [&](size_t input_column) { return projection.payload_column[input_column]; }),
      format(client_context, rows) {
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
	//! Keeps the sink progress monotonic
	MonotonicProgress sink_progress;
};

class SortLocalSinkState : public LocalSinkState {
public:
	SortLocalSinkState(ClientContext &context, const std::vector<std::unique_ptr<Expression>> &order_expressions,
	                   const irs::KeyedRows &columns, const irs::RowSorter &sorter)
	    : executor(context, order_expressions), sorter_local(sorter) {
		order_values.Initialize(context, columns.OrderTypes());
		columns.Initialize(BufferAllocator::Get(context), rows);
	}

	ExpressionExecutor executor;
	DataChunk order_values;
	DataChunk rows;
	irs::RowSorter::Local sorter_local;
};

std::unique_ptr<GlobalSinkState> Sort::GetGlobalSinkState(ClientContext &context) const {
	return std::make_unique<SortGlobalSinkState>(context, format);
}

std::unique_ptr<LocalSinkState> Sort::GetLocalSinkState(ExecutionContext &context, GlobalSinkState &gstate) const {
	return std::make_unique<SortLocalSinkState>(context.client, order_expressions, rows,
	                                            gstate.Cast<SortGlobalSinkState>().sorter);
}

SinkResultType Sort::Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSinkState>();
	auto &lstate = input.local_state.Cast<SortLocalSinkState>();
	if (chunk.size() == 0) {
		return SinkResultType::NEED_MORE_INPUT;
	}
	lstate.order_values.Reset();
	lstate.executor.Execute(chunk, lstate.order_values);
	lstate.rows.Reset();
	for (idx_t i = 0; i < projection.payload.size(); i++) {
		lstate.rows.data[i].Reference(chunk.data[projection.payload[i]]);
	}
	rows.ReferenceKeys(lstate.order_values, projection.payload.size(), lstate.rows);
	lstate.rows.SetChildCardinality(chunk.size());
	gstate.sorter.Append(lstate.sorter_local, lstate.rows);
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType Sort::Combine(ExecutionContext &, OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSinkState>();
	gstate.sorter.Finish(input.local_state.Cast<SortLocalSinkState>().sorter_local);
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
	SortGlobalSourceState(irs::RowSorter &sorter, idx_t exact_rows)
	    : total_rows(sorter.Rows()),
	      merging(total_rows == 0 ? irs::RowSorter::Merging {} : sorter.StartMerge(exact_rows)),
	      parts(merging.merge ? merging.merge->Parts() : 0), unfinished_parts(parts) {
	}

	idx_t MaxThreads() override {
		return MaxValue<idx_t>(MinValue<idx_t>(parts, merging.threads), 1);
	}

	bool IsFinished() const {
		return scanned_rows.load(std::memory_order_relaxed) == total_rows;
	}

	void FinishPart() {
		if (unfinished_parts.fetch_sub(1, std::memory_order_acq_rel) == 1) {
			merging.merge.reset();
			merging.memory.reset();
		}
	}

	const idx_t total_rows;
	irs::RowSorter::Merging merging;
	const idx_t parts;
	std::atomic<idx_t> next_part {0};
	std::atomic<idx_t> unfinished_parts;
	std::atomic<idx_t> scanned_rows {0};

	//! Materialized column data (optional)
	std::unique_ptr<BatchedDataCollection> column_data;
};

class SortLocalSourceState : public LocalSourceState {
public:
	SortLocalSourceState(const irs::RowFormat &format, const std::vector<column_t> &columns) : gatherer(format, columns) {
	}

	idx_t part = 0;
	std::optional<irs::RowMerge::Scan> scan;
	std::array<irs::ordering::WordRow, STANDARD_VECTOR_SIZE> rows;
	irs::RowGatherer gatherer;
};

std::unique_ptr<GlobalSourceState> Sort::GetGlobalSourceState(ClientContext &context, GlobalSinkState &sink,
                                                              optional_idx batch_size) const {
	idx_t exact_rows = 0;
	if (context.config.verify_parallelism) {
		exact_rows = STANDARD_VECTOR_SIZE;
	} else if (batch_size.IsValid() && batch_size.GetIndex() != 0) {
		const auto rows = MinValue<idx_t>(batch_size.GetIndex(), DEFAULT_ROW_GROUP_SIZE);
		exact_rows = DEFAULT_ROW_GROUP_SIZE / rows * rows;
	}
	return std::make_unique<SortGlobalSourceState>(sink.Cast<SortGlobalSinkState>().sorter, exact_rows);
}

std::unique_ptr<LocalSourceState> Sort::GetLocalSourceState(ExecutionContext &, GlobalSourceState &) const {
	return std::make_unique<SortLocalSourceState>(format, projection.output);
}

SourceResultType Sort::GetData(ExecutionContext &, DataChunk &chunk, OperatorSourceInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSourceState>();
	auto &lstate = input.local_state.Cast<SortLocalSourceState>();
	idx_t count = 0;
	while (count == 0) {
		if (!lstate.scan) {
			lstate.part = gstate.next_part.fetch_add(1, std::memory_order_relaxed);
			if (lstate.part >= gstate.parts) {
				return SourceResultType::FINISHED;
			}
			lstate.scan.emplace(*gstate.merging.merge, lstate.part);
		}
		count = lstate.scan->Next(lstate.rows);
		if (count == 0) {
			lstate.scan.reset();
			gstate.FinishPart();
		}
	}
	const auto locations = lstate.gatherer.Rows();
	for (idx_t i = 0; i < count; i++) {
		locations[i] = irs::RowAt(lstate.rows[i].row);
	}
	lstate.gatherer.Gather(count, chunk);
	gstate.scanned_rows.fetch_add(count, std::memory_order_relaxed);
	return SourceResultType::HAVE_MORE_OUTPUT;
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
	std::vector<LogicalType> types;
	types.reserve(projection.output.size());
	for (const auto column : projection.output) {
		types.push_back(rows.Types()[column]);
	}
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
