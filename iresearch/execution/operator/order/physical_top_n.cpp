#include "iresearch/execution/operator/order/physical_top_n.hpp"
#include "iresearch/common/atomic.hpp"

#include "iresearch/common/assert.hpp"
#include "iresearch/common/sorting/key_vectors.hpp"
#include "iresearch/common/sorting/keyed_rows.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/utils/ordering/select.hpp"
#include "iresearch/utils/ordering/top_k.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <memory>
#include <span>

namespace duckdb {

PhysicalTopN::PhysicalTopN(PhysicalPlan &physical_plan, std::vector<LogicalType> types, std::vector<BoundOrderByNode> orders,
                           idx_t limit, idx_t offset, std::shared_ptr<DynamicFilterData> dynamic_filter_p,
                           idx_t estimated_cardinality, std::vector<idx_t> projections_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::TOP_N, std::move(types), estimated_cardinality),
      orders(std::move(orders)), limit(limit), offset(offset), dynamic_filter(std::move(dynamic_filter_p)),
      projections(std::move(projections_p)) {
}

PhysicalTopN::~PhysicalTopN() {
}

namespace {

using irs::KeyVectors;
using irs::ordering::WordRow;

} // namespace

class TopNHeap {
public:
	TopNHeap(ClientContext &context, const PhysicalTopN &op, const irs::KeyedRows &columns);

	void Sink(DataChunk &input, SortKeyBoundary &boundary);
	void Combine(TopNHeap &other);
	void Finalize();

	std::vector<sel_t> ScanOrder(idx_t offset) const;
	void Scan(sel_t *order, idx_t count, DataChunk &chunk) const;

private:
	void SetKeys(KeyVectors &keys, const DataChunk &chunk) const;
	void ReferenceRows(DataChunk &input);
	bool Append(const DataChunk &source, std::span<const WordRow> added);
	void Compact();
	void Publish(SortKeyBoundary &boundary);
	void PublishQuantiles(SortKeyBoundary &boundary);
	const std::string &KeyBytes(idx_t row);

	idx_t CompactionThreshold() const {
		return MaxValue<idx_t>(STANDARD_VECTOR_SIZE * 5ULL, 2ULL * heap_size);
	}

	idx_t InitialCapacity() const {
		return MinValue<idx_t>(STANDARD_VECTOR_SIZE * 100ULL, CompactionThreshold()) + STANDARD_VECTOR_SIZE;
	}

private:
	Allocator &allocator;
	const std::vector<idx_t> &projections;
	const irs::KeyedRows &columns;
	const idx_t heap_size;

	ExpressionExecutor executor;
	DataChunk sort_chunk;
	SortKeyBoundaryFilter boundary_filter;
	SelectionVector passed_sel;
	SelectionVector added_sel;

	DataChunk input_rows;
	KeyVectors input_keys;
	std::unique_ptr<WordRow[]> input_items;

	std::unique_ptr<DataChunk> rows;
	KeyVectors row_keys;
	irs::ordering::TopRows<KeyVectors::Keys> best;
	std::vector<WordRow> sorted;
	std::string key_bytes;

	//! This heap's slot among the shared boundary's producers, and the size at which it next reports there
	idx_t producer = DConstants::INVALID_INDEX;
	idx_t next_contribution;
};

TopNHeap::TopNHeap(ClientContext &context, const PhysicalTopN &op, const irs::KeyedRows &columns_p)
    : allocator(BufferAllocator::Get(context)), projections(op.projections), columns(columns_p),
      heap_size(op.limit + op.offset), executor(context),
      boundary_filter(allocator, columns.OrderTypes(), columns.OrderModifiers()), passed_sel(STANDARD_VECTOR_SIZE),
      added_sel(STANDARD_VECTOR_SIZE), input_keys(columns.KeyTypes(), columns.KeyModifiers(), columns.KeyRanges()),
      input_items(std::make_unique_for_overwrite<WordRow[]>(STANDARD_VECTOR_SIZE)),
      row_keys(columns.KeyTypes(), columns.KeyModifiers(), columns.KeyRanges()), best(heap_size, row_keys.SortKeys()),
      next_contribution(MaxValue<idx_t>(heap_size / 16, 1)) {
	for (const auto &order : op.orders) {
		executor.AddExpression(*order.expression);
	}
	sort_chunk.Initialize(allocator, columns.OrderTypes());
	columns.Initialize(allocator, input_rows);
}

void TopNHeap::SetKeys(KeyVectors &keys, const DataChunk &chunk) const {
	for (idx_t i = 0; i < columns.Keys().size(); i++) {
		keys.Set(i, chunk.data[columns.Keys()[i].column]);
	}
}

void TopNHeap::ReferenceRows(DataChunk &input) {
	input_rows.Reset();
	for (idx_t i = 0; i < input.ColumnCount(); i++) {
		input_rows.data[i].Reference(input.data[i]);
	}
	columns.ReferenceKeys(sort_chunk, input.ColumnCount(), input_rows);
	input_rows.SetChildCardinality(input.size());
}

void TopNHeap::Sink(DataChunk &input, SortKeyBoundary &boundary) {
	if (heap_size == 0) {
		return;
	}
	sort_chunk.Reset();
	executor.Execute(input, sort_chunk);
	if (boundary_filter.Refresh(boundary)) {
		idx_t before;
		const auto passed = boundary_filter.Select(sort_chunk, false, passed_sel, before);
		if (passed == 0) {
			return;
		}
		if (passed < input.size()) {
			sort_chunk.Slice(passed_sel, passed);
			input.Slice(passed_sel, passed);
		}
	}
	ReferenceRows(input);
	SetKeys(input_keys, input_rows);
	const std::span<WordRow> added {input_items.get(), input.size()};
	for (idx_t i = 0; i < added.size(); i++) {
		added[i].row = i;
	}
	const auto keys = input_keys.SortKeys();
	keys.Load(added.data(), added.size(), 0);
	if (added.size() > heap_size) {
		irs::ordering::SelectRows(added.data(), added.size(), heap_size - 1, keys);
	}
	if (Append(input_rows, added.first(MinValue<idx_t>(added.size(), heap_size)))) {
		Publish(boundary);
	} else if (!best.Full()) {
		PublishQuantiles(boundary);
	}
}

bool TopNHeap::Append(const DataChunk &source, std::span<const WordRow> added) {
	if (!rows) {
		rows = std::make_unique<DataChunk>();
		rows->Initialize(allocator, columns.Types(), InitialCapacity());
	}
	const auto first = rows->size();
	std::array<WordRow, STANDARD_VECTOR_SIZE> appended;
	for (idx_t i = 0; i < added.size(); i++) {
		added_sel.set_index(i, added[i].row);
		appended[i] = {added[i].word, first + i};
	}
	rows->Append(source, added_sel, added.size(), VectorAppendMode::ALLOW_RESIZE);
	SetKeys(row_keys, *rows);
	const auto improved = best.Add(std::span {appended}.first(added.size()));
	if (rows->size() >= CompactionThreshold()) {
		Compact();
	}
	return improved;
}

void TopNHeap::Compact() {
	auto compacted = std::make_unique<DataChunk>();
	best.Rewrite([&](std::span<WordRow> kept_rows) {
		SelectionVector kept(kept_rows.size());
		for (idx_t i = 0; i < kept_rows.size(); i++) {
			kept.set_index(i, kept_rows[i].row);
			kept_rows[i].row = i;
		}
		compacted->Initialize(allocator, columns.Types(), InitialCapacity());
		compacted->Append(*rows, kept, kept_rows.size(), VectorAppendMode::ALLOW_RESIZE);
		rows = std::move(compacted);
		SetKeys(row_keys, *rows);
	});
}

const std::string &TopNHeap::KeyBytes(idx_t row) {
	key_bytes.clear();
	for (idx_t i = 0; i < columns.Keys().size(); i++) {
		const auto &key = columns.Keys()[i];
		const auto &column = rows->data[key.column];
		if (key.is_encoded) {
			key_bytes += FlatVector::GetData<string_t>(column)[row].AsView();
			continue;
		}
		const auto &type = column.GetType();
		const auto is_valid = FlatVector::Validity(column).RowIsValid(row);
		const auto value = FlatVector::GetData(column) + row * GetTypeIdSize(type.InternalType());
		CreateSortKeyHelpers::AppendSortKey(type, is_valid ? value : nullptr, columns.OrderModifiers()[i], key_bytes);
	}
	return key_bytes;
}

void TopNHeap::Publish(SortKeyBoundary &boundary) {
	boundary.Update(string_t(KeyBytes(best.Worst().row)));
}

void TopNHeap::PublishQuantiles(SortKeyBoundary &boundary) {
	const auto count = best.Size();
	if (heap_size <= 8 * STANDARD_VECTOR_SIZE || count < next_contribution) {
		return;
	}
	if (producer == DConstants::INVALID_INDEX) {
		producer = boundary.NewProducer();
	}
	static constexpr idx_t QUANTILES = 8;
	D_ASSERT(count >= QUANTILES);
	std::vector<SortKeyBoundary::Quantile> quantiles;
	quantiles.reserve(QUANTILES);
	best.Rewrite([&](std::span<WordRow> rest) {
		idx_t before = 0;
		for (idx_t q = 1; q <= QUANTILES; q++) {
			const auto until = (count * q + QUANTILES - 1) / QUANTILES;
			const auto nth = until - before - 1;
			irs::ordering::SelectRows(rest.data(), rest.size(), nth, row_keys.SortKeys());
			quantiles.push_back({KeyBytes(rest[nth].row), until});
			rest = rest.subspan(nth + 1);
			before = until;
		}
	});
	boundary.Contribute(producer, std::move(quantiles), heap_size);
	next_contribution = count * 2;
}

void TopNHeap::Combine(TopNHeap &other) {
	if (other.sorted.empty()) {
		return;
	}
	if (!sorted.empty()) {
		best.Add(sorted);
		sorted.clear();
	}
	const auto keys = row_keys.KeyRows();
	const auto other_keys = other.row_keys.KeyRows();
	std::span<const WordRow> added {other.sorted};
	while (true) {
		if (best.Full()) {
			const auto worst = best.Worst();
			const auto end = absl::c_partition_point(added, [&](const WordRow &row) {
				return row.word != worst.word ? row.word < worst.word : other_keys.Less(row, keys, worst, 0);
			});
			added = added.first(NumericCast<size_t>(end - added.begin()));
		}
		if (added.empty()) {
			return;
		}
		const auto count = MinValue<idx_t>(added.size(), STANDARD_VECTOR_SIZE);
		Append(*other.rows, added.first(count));
		added = added.subspan(count);
	}
}

void TopNHeap::Finalize() {
	if (best.Size() != 0) {
		sorted = best.TakeSorted();
	}
}

std::vector<sel_t> TopNHeap::ScanOrder(idx_t offset) const {
	std::vector<sel_t> order;
	order.reserve(sorted.size() - MinValue<idx_t>(offset, sorted.size()));
	for (idx_t i = offset; i < sorted.size(); i++) {
		order.push_back(UnsafeNumericCast<sel_t>(sorted[i].row));
	}
	return order;
}

void TopNHeap::Scan(sel_t *order, idx_t count, DataChunk &chunk) const {
	const SelectionVector scan_sel(order, count);
	D_ASSERT(projections.size() == chunk.ColumnCount());
	for (idx_t i = 0; i < projections.size(); ++i) {
		chunk.data[i].Slice(rows->data[projections[i]], scan_sel, count);
	}
	chunk.SetCardinalityUnsafe(count);
}

class TopNGlobalSinkState : public GlobalSinkState {
public:
	explicit TopNGlobalSinkState(const PhysicalTopN &op)
	    : columns(op.orders, op.children[0].get().types, [](size_t input) { return input; }),
	      boundary_value(op.orders[0].expression->GetReturnType(),
	                     OrderModifiers(op.orders[0].type, op.orders[0].null_order), op.dynamic_filter) {
	}

	const irs::KeyedRows columns;
	absl::Mutex lock;
	std::unique_ptr<TopNHeap> heap;
	SortKeyBoundary boundary_value;
};

class TopNLocalSinkState : public LocalSinkState {
public:
	TopNLocalSinkState(ClientContext &context, const PhysicalTopN &op)
	    : heap(std::make_unique<TopNHeap>(context, op, op.sink_state->Cast<TopNGlobalSinkState>().columns)) {
	}

	std::unique_ptr<TopNHeap> heap;
};

std::unique_ptr<LocalSinkState> PhysicalTopN::GetLocalSinkState(ExecutionContext &context) const {
	return std::make_unique<TopNLocalSinkState>(context.client, *this);
}

std::unique_ptr<GlobalSinkState> PhysicalTopN::GetGlobalSinkState(ClientContext &) const {
	if (dynamic_filter) {
		dynamic_filter->Reset();
	}
	return std::make_unique<TopNGlobalSinkState>(*this);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PhysicalTopN::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	// append to the local sink state
	auto &gstate = input.global_state.Cast<TopNGlobalSinkState>();
	auto &sink = input.local_state.Cast<TopNLocalSinkState>();
	sink.heap->Sink(chunk, gstate.boundary_value);
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalTopN::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<TopNGlobalSinkState>();
	auto &lstate = input.local_state.Cast<TopNLocalSinkState>();

	lstate.heap->Finalize();
	absl::MutexLock guard(gstate.lock);
	if (gstate.heap) {
		gstate.heap->Combine(*lstate.heap);
	} else {
		gstate.heap = std::move(lstate.heap);
	}

	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PhysicalTopN::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                        OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<TopNGlobalSinkState>();
	if (gstate.heap) {
		gstate.heap->Finalize();
	}
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class TopNLocalSourceState : public LocalSourceState {
public:
	idx_t pos = DConstants::INVALID_INDEX;
	idx_t end = DConstants::INVALID_INDEX;
	idx_t batch_index = DConstants::INVALID_INDEX;
};

class TopNGlobalSourceState : public GlobalSourceState {
public:
	explicit TopNGlobalSourceState(std::vector<sel_t> order) : order(std::move(order)) {
	}

	idx_t MaxThreads() override {
		return MaxValue<idx_t>(order.size() / TUPLES_PER_BATCH, 1);
	}

public:
	static constexpr idx_t CHUNKS_PER_BATCH = 60;
	static constexpr idx_t TUPLES_PER_BATCH = CHUNKS_PER_BATCH * STANDARD_VECTOR_SIZE;

	std::vector<sel_t> order;
	idx_t pos = 0;
	idx_t batch_index = 0;
	std::atomic<idx_t> rows_scanned {0};
};

std::unique_ptr<GlobalSourceState> PhysicalTopN::GetGlobalSourceState(ClientContext &context) const {
	const auto &heap = sink_state->Cast<TopNGlobalSinkState>().heap;
	return std::make_unique<TopNGlobalSourceState>(heap ? heap->ScanOrder(offset) : std::vector<sel_t>());
}

ProgressData PhysicalTopN::GetProgress(ClientContext &context, GlobalSourceState &gstate) const {
	auto &state = gstate.Cast<TopNGlobalSourceState>();
	if (state.order.empty()) {
		return ProgressData {1.0, 1.0, false};
	}
	return ProgressData {double(state.rows_scanned.load()), double(state.order.size()), false};
}

std::unique_ptr<LocalSourceState> PhysicalTopN::GetLocalSourceState(ExecutionContext &context,
                                                               GlobalSourceState &gstate) const {
	return std::make_unique<TopNLocalSourceState>();
}

SourceResultType PhysicalTopN::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                               OperatorSourceInput &input) const {
	if (limit == 0) {
		return SourceResultType::FINISHED;
	}
	auto &sink = sink_state->Cast<TopNGlobalSinkState>();
	auto &gstate = input.global_state.Cast<TopNGlobalSourceState>();
	auto &lstate = input.local_state.Cast<TopNLocalSourceState>();

	if (lstate.pos == lstate.end) {
		// Obtain new scan indices from the global state
		absl::MutexLock guard(gstate.lock);
		lstate.pos = gstate.pos;
		gstate.pos += TopNGlobalSourceState::TUPLES_PER_BATCH;
		lstate.end = gstate.pos;
		lstate.batch_index = gstate.batch_index++;
	}
	if (lstate.pos >= gstate.order.size()) {
		return SourceResultType::FINISHED;
	}
	const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, gstate.order.size() - lstate.pos);
	sink.heap->Scan(gstate.order.data() + lstate.pos, count, chunk);
	lstate.pos += STANDARD_VECTOR_SIZE;
	gstate.rows_scanned.fetch_add(count, std::memory_order_relaxed);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

OperatorPartitionData PhysicalTopN::GetPartitionData(ExecutionContext &context, DataChunk &chunk,
                                                     GlobalSourceState &gstate_p, LocalSourceState &lstate_p,
                                                     const OperatorPartitionInfo &partition_info) const {
	if (partition_info.RequiresPartitionColumns()) {
		throw InternalException("PhysicalOrder::GetPartitionData: partition columns not supported");
	}
	auto &lstate = lstate_p.Cast<TopNLocalSourceState>();
	return OperatorPartitionData(lstate.batch_index);
}

void PhysicalTopN::TopNParamsToString(InsertionOrderPreservingMap<std::string> &result, idx_t limit, idx_t offset,
                                      const std::vector<OrderParam> &order_params) {
	result["Top"] = absl::StrCat(limit);
	if (offset > 0) {
		result["Offset"] = absl::StrCat(offset);
	}
	result["Order By"] = absl::StrJoin(order_params, "\n", [](std::string *out, const OrderParam &order) {
		absl::StrAppend(out, order.expression, " ", order.type == OrderType::DESCENDING ? "DESC" : "ASC");
	});
}

InsertionOrderPreservingMap<std::string> PhysicalTopN::ParamsToString() const {
	InsertionOrderPreservingMap<std::string> result;
	std::vector<OrderParam> order_params;
	for (auto &order : orders) {
		order_params.push_back({order.expression->ToString(), order.type});
	}
	TopNParamsToString(result, limit, offset, order_params);
	SetEstimatedCardinality(result, estimated_cardinality);
	return result;
}

} // namespace duckdb
