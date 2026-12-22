#include "iresearch/execution/operator/order/physical_top_n.hpp"

#include "iresearch/common/sorting/keyed_rows.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/top_n_rows.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <memory>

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

class TopNGlobalSinkState : public GlobalSinkState {
public:
	explicit TopNGlobalSinkState(const PhysicalTopN &op)
	    : columns(op.orders, op.children[0].get().types, op.projections, irs::KeyedRows::Texts::Whole),
	      boundary(columns.OrderTypes()[0], columns.OrderModifiers()[0], op.dynamic_filter) {
	}

	const irs::KeyedRows columns;
	SortKeyBoundary boundary;
	irs::PairwiseMerge<irs::TopNRows> merge;
	std::unique_ptr<irs::TopNRows> top;
	std::vector<sel_t> order;
};

class TopNLocalSinkState : public LocalSinkState {
public:
	TopNLocalSinkState(ClientContext &context, const PhysicalTopN &op, TopNGlobalSinkState &gstate)
	    : allocator(BufferAllocator::Get(context)), executor(context),
	      filter(allocator, gstate.columns.OrderTypes(), gstate.columns.OrderModifiers()) {
		for (const auto &order : op.orders) {
			executor.AddExpression(*order.expression);
		}
		orders.Initialize(allocator, gstate.columns.OrderTypes());
		if (op.limit != 0) {
			top = std::make_unique<irs::TopNRows>(allocator, gstate.columns, op.limit + op.offset, gstate.boundary);
		}
	}

	Allocator &allocator;
	ExpressionExecutor executor;
	DataChunk orders;
	SortKeyBoundaryFilter filter;
	SelectionVector sel {STANDARD_VECTOR_SIZE};
	std::unique_ptr<irs::TopNRows> top;
};

std::unique_ptr<LocalSinkState> PhysicalTopN::GetLocalSinkState(ExecutionContext &context) const {
	return std::make_unique<TopNLocalSinkState>(context.client, *this, sink_state->Cast<TopNGlobalSinkState>());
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
SinkResultType PhysicalTopN::Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<TopNGlobalSinkState>();
	auto &lstate = input.local_state.Cast<TopNLocalSinkState>();
	if (!lstate.top) {
		return SinkResultType::NEED_MORE_INPUT;
	}
	auto &orders = lstate.orders;
	orders.Reset();
	lstate.executor.Execute(chunk, orders);
	const auto passed = lstate.filter.Select(gstate.boundary, orders, false, lstate.sel);
	if (passed == 0) {
		return SinkResultType::NEED_MORE_INPUT;
	}
	if (passed != chunk.size()) {
		orders.Slice(lstate.sel, passed);
		chunk.Slice(lstate.sel, passed);
	}
	lstate.top->Add(chunk, orders);
	lstate.top->ShareQuantiles();
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalTopN::Combine(ExecutionContext &, OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<TopNGlobalSinkState>();
	auto &lstate = input.local_state.Cast<TopNLocalSinkState>();
	if (lstate.top) {
		gstate.merge.Add(std::move(lstate.top));
	}
	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PhysicalTopN::Finalize(Pipeline &, Event &, ClientContext &, OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<TopNGlobalSinkState>();
	gstate.top = gstate.merge.Take();
	if (gstate.top) {
		gstate.order = gstate.top->Sort();
	}
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class TopNLocalSourceState : public LocalSourceState {
public:
	idx_t begin = 0;
	idx_t end = 0;
	idx_t batch_index = DConstants::INVALID_INDEX;
};

class TopNGlobalSourceState : public GlobalSourceState {
public:
	explicit TopNGlobalSourceState(idx_t rows) : rows(rows) {
	}

	idx_t MaxThreads() override {
		return MaxValue<idx_t>(rows / ROWS_PER_BATCH, 1);
	}

	static constexpr idx_t ROWS_PER_BATCH = 60 * STANDARD_VECTOR_SIZE;

	const idx_t rows;
	std::atomic<idx_t> next_batch {0};
	std::atomic<idx_t> rows_scanned {0};
};

std::unique_ptr<GlobalSourceState> PhysicalTopN::GetGlobalSourceState(ClientContext &) const {
	const auto rows = sink_state->Cast<TopNGlobalSinkState>().order.size();
	return std::make_unique<TopNGlobalSourceState>(rows - MinValue<idx_t>(offset, rows));
}

ProgressData PhysicalTopN::GetProgress(ClientContext &, GlobalSourceState &gstate_p) const {
	auto &gstate = gstate_p.Cast<TopNGlobalSourceState>();
	if (gstate.rows == 0) {
		return ProgressData {1.0, 1.0, false};
	}
	return ProgressData {double(gstate.rows_scanned.load(std::memory_order_relaxed)), double(gstate.rows), false};
}

std::unique_ptr<LocalSourceState> PhysicalTopN::GetLocalSourceState(ExecutionContext &, GlobalSourceState &) const {
	return std::make_unique<TopNLocalSourceState>();
}

SourceResultType PhysicalTopN::GetDataInternal(ExecutionContext &, DataChunk &chunk, OperatorSourceInput &input) const {
	auto &sink = sink_state->Cast<TopNGlobalSinkState>();
	auto &gstate = input.global_state.Cast<TopNGlobalSourceState>();
	auto &lstate = input.local_state.Cast<TopNLocalSourceState>();
	if (lstate.begin == lstate.end) {
		lstate.batch_index = gstate.next_batch.fetch_add(1, std::memory_order_relaxed);
		lstate.begin = lstate.batch_index * TopNGlobalSourceState::ROWS_PER_BATCH;
		if (lstate.begin >= gstate.rows) {
			lstate.begin = lstate.end;
			return SourceResultType::FINISHED;
		}
		lstate.end = MinValue(lstate.begin + TopNGlobalSourceState::ROWS_PER_BATCH, gstate.rows);
	}
	const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, lstate.end - lstate.begin);
	const SelectionVector sel(sink.order.data() + offset + lstate.begin, count);
	const auto &output = sink.columns.Output();
	for (idx_t i = 0; i < output.size(); i++) {
		chunk.data[i].Slice(sink.top->Rows().data[output[i]], sel, count);
	}
	chunk.SetCardinalityUnsafe(count);
	lstate.begin += count;
	gstate.rows_scanned.fetch_add(count, std::memory_order_relaxed);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

OperatorPartitionData PhysicalTopN::GetPartitionData(ExecutionContext &, DataChunk &, GlobalSourceState &,
                                                     LocalSourceState &lstate,
                                                     const OperatorPartitionInfo &partition_info) const {
	if (partition_info.RequiresPartitionColumns()) {
		throw InternalException("PhysicalTopN::GetPartitionData: partition columns not supported");
	}
	return OperatorPartitionData(lstate.Cast<TopNLocalSourceState>().batch_index);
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
