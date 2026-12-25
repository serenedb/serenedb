#include "iresearch/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"

#include "iresearch/execution/perfect_aggregate_hashtable.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/main/client_context.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

PhysicalPerfectHashAggregate::PhysicalPerfectHashAggregate(PhysicalPlan &physical_plan, ClientContext &context,
                                                           std::vector<LogicalType> types_p,
                                                           std::vector<std::unique_ptr<Expression>> aggregates_p,
                                                           std::vector<std::unique_ptr<Expression>> groups_p,
                                                           const std::vector<std::unique_ptr<BaseStatistics>> &group_stats,
                                                           std::vector<idx_t> required_bits_p, idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::PERFECT_HASH_GROUP_BY, std::move(types_p),
                       estimated_cardinality),
      groups(std::move(groups_p)), aggregates(std::move(aggregates_p)), required_bits(std::move(required_bits_p)) {
	D_ASSERT(groups.size() == group_stats.size());
	group_minima.reserve(group_stats.size());
	for (auto &stats : group_stats) {
		D_ASSERT(stats);
		auto &nstats = *stats;
		D_ASSERT(NumericStats::HasMin(nstats));
		group_minima.push_back(NumericStats::Min(nstats));
	}
	for (auto &expr : groups) {
		group_types.push_back(expr->GetReturnType());
	}

	std::vector<BoundAggregateExpression *> bindings;
	std::vector<LogicalType> payload_types_filters;
	for (auto &expr : aggregates) {
		D_ASSERT(expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE);
		D_ASSERT(expr->IsAggregate());
		auto &aggr = expr->Cast<BoundAggregateExpression>();
		bindings.push_back(&aggr);

		D_ASSERT(!aggr.IsDistinct());
		D_ASSERT(aggr.Function().HasStateCombineCallback());
		for (auto &child : aggr.GetChildren()) {
			payload_types.push_back(child->GetReturnType());
		}
		if (aggr.GetFilter()) {
			payload_types_filters.push_back(aggr.GetFilter()->GetReturnType());
		}
	}
	for (const auto &pay_filters : payload_types_filters) {
		payload_types.push_back(pay_filters);
	}
	aggregate_objects = AggregateObject::CreateAggregateObjects(bindings);

	// filter_indexes must be pre-built, not lazily instantiated in parallel...
	idx_t aggregate_input_idx = 0;
	for (auto &aggregate : aggregates) {
		auto &aggr = aggregate->Cast<BoundAggregateExpression>();
		aggregate_input_idx += aggr.GetChildren().size();
	}
	for (auto &aggregate : aggregates) {
		auto &aggr = aggregate->Cast<BoundAggregateExpression>();
		if (aggr.GetFilter()) {
			auto &filter_ref = *aggr.GetFilter();
			auto &bound_ref_expr = filter_ref.Cast<BoundReferenceExpression>();
			auto it = filter_indexes.find(filter_ref);
			if (it == filter_indexes.end()) {
				filter_indexes[filter_ref] = bound_ref_expr.Index();
				bound_ref_expr.IndexMutable() = aggregate_input_idx++;
			} else {
				++aggregate_input_idx;
			}
		}
	}
}

std::unique_ptr<PerfectAggregateHashTable> PhysicalPerfectHashAggregate::CreateHT(Allocator &allocator,
                                                                             ClientContext &context) const {
	auto result = std::make_unique<PerfectAggregateHashTable>(context, allocator, group_types, payload_types,
	                                                          aggregate_objects, group_minima, required_bits);
	if (group_limit.filter) {
		result->TrackBound(group_limit.filter_column, group_limit);
	}
	return result;
}

void PhysicalPerfectHashAggregate::LimitGroups(GroupLimit limit) {
	if (limit.filter && limit.filter_groups > 0 && limit.filter->constant.type() == group_types[limit.filter_column]) {
		group_limit = std::move(limit);
	}
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class PerfectHashAggregateGlobalState : public GlobalSinkState {
public:
	PerfectHashAggregateGlobalState(const PhysicalPerfectHashAggregate &op, ClientContext &context)
	    : ht(op.CreateHT(Allocator::Get(context), context)) {
	}

	//! The lock for updating the global aggregate state
	absl::Mutex lock;
	//! The global aggregate hash table
	std::unique_ptr<PerfectAggregateHashTable> ht;
	optional_idx bound;

	void PublishBound(const PhysicalPerfectHashAggregate &op, idx_t new_bound) {
		absl::MutexLock l(lock);
		if (ht->IsTighterBound(new_bound, bound)) {
			bound = new_bound;
			op.group_limit.filter->SetValue(ht->BoundValue(new_bound, op.group_types[op.group_limit.filter_column]));
		}
	}
};

class PerfectHashAggregateLocalState : public LocalSinkState {
public:
	explicit PerfectHashAggregateLocalState(const PhysicalPerfectHashAggregate &op) {
		group_chunk.InitializeEmpty(op.group_types);
		if (!op.payload_types.empty()) {
			aggregate_input_chunk.InitializeEmpty(op.payload_types);
		}
	}

	//! The local aggregate hash table
	std::unique_ptr<PerfectAggregateHashTable> ht;
	DataChunk group_chunk;
	DataChunk aggregate_input_chunk;
};

std::unique_ptr<GlobalSinkState> PhysicalPerfectHashAggregate::GetGlobalSinkState(ClientContext &context) const {
	if (group_limit.filter) {
		group_limit.filter->Reset();
	}
	return std::make_unique<PerfectHashAggregateGlobalState>(*this, context);
}

std::unique_ptr<LocalSinkState> PhysicalPerfectHashAggregate::GetLocalSinkState(ExecutionContext &context) const {
	return std::make_unique<PerfectHashAggregateLocalState>(*this);
}

SinkResultType PhysicalPerfectHashAggregate::Sink(ExecutionContext &context, DataChunk &chunk,
                                                  OperatorSinkInput &input) const {
	auto &lstate = input.local_state.Cast<PerfectHashAggregateLocalState>();
	DataChunk &group_chunk = lstate.group_chunk;
	DataChunk &aggregate_input_chunk = lstate.aggregate_input_chunk;

	for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
		auto &group = groups[group_idx];
		D_ASSERT(group->GetExpressionType() == ExpressionType::BOUND_REF);
		auto &bound_ref_expr = group->Cast<BoundReferenceExpression>();
		group_chunk.data[group_idx].Reference(chunk.data[bound_ref_expr.Index()]);
	}
	idx_t aggregate_input_idx = 0;
	for (auto &aggregate : aggregates) {
		auto &aggr = aggregate->Cast<BoundAggregateExpression>();
		for (auto &child_expr : aggr.GetChildren()) {
			D_ASSERT(child_expr->GetExpressionType() == ExpressionType::BOUND_REF);
			auto &bound_ref_expr = child_expr->Cast<BoundReferenceExpression>();
			aggregate_input_chunk.data[aggregate_input_idx++].Reference(chunk.data[bound_ref_expr.Index()]);
		}
	}
	for (auto &aggregate : aggregates) {
		auto &aggr = aggregate->Cast<BoundAggregateExpression>();
		if (aggr.GetFilter()) {
			auto it = filter_indexes.find(*aggr.GetFilter());
			D_ASSERT(it != filter_indexes.end());
			aggregate_input_chunk.data[aggregate_input_idx++].Reference(chunk.data[it->second]);
		}
	}

	group_chunk.Verify(context.client.db);
	aggregate_input_chunk.Verify(context.client.db);
	D_ASSERT(aggregate_input_chunk.ColumnCount() == 0 || group_chunk.size() == aggregate_input_chunk.size());

	if (!lstate.ht) {
		lstate.ht = CreateHT(Allocator::Get(context.client), context.client);
	}
	lstate.ht->AddChunk(group_chunk, aggregate_input_chunk);
	if (const auto bound = lstate.ht->TakeNewBound(); bound.IsValid()) {
		input.global_state.Cast<PerfectHashAggregateGlobalState>().PublishBound(*this, bound.GetIndex());
	}
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalPerfectHashAggregate::Combine(ExecutionContext &context,
                                                            OperatorSinkCombineInput &input) const {
	auto &lstate = input.local_state.Cast<PerfectHashAggregateLocalState>();
	auto &gstate = input.global_state.Cast<PerfectHashAggregateGlobalState>();
	if (!lstate.ht) {
		return SinkCombineResultType::FINISHED;
	}

	absl::MutexLock l(gstate.lock);
	gstate.ht->Combine(*lstate.ht);

	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class PerfectHashAggregateState : public GlobalSourceState {
public:
	PerfectHashAggregateState() : ht_scan_position(0) {
	}

	//! The current position to scan the HT for output tuples
	idx_t ht_scan_position;
	std::atomic<idx_t> scanned_slots {0};
};

std::unique_ptr<GlobalSourceState> PhysicalPerfectHashAggregate::GetGlobalSourceState(ClientContext &context) const {
	return std::make_unique<PerfectHashAggregateState>();
}

ProgressData PhysicalPerfectHashAggregate::GetProgress(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &state = gstate_p.Cast<PerfectHashAggregateState>();
	auto &gstate = sink_state->Cast<PerfectHashAggregateGlobalState>();
	return ProgressData {double(state.scanned_slots.load()), double(gstate.ht->Capacity()), false};
}

void PhysicalPerfectHashAggregate::SourceFinished(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &state = gstate_p.Cast<PerfectHashAggregateState>();
	auto &gstate = sink_state->Cast<PerfectHashAggregateGlobalState>();
	state.scanned_slots = gstate.ht->Capacity();
}

SourceResultType PhysicalPerfectHashAggregate::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                               OperatorSourceInput &input) const {
	auto &state = input.global_state.Cast<PerfectHashAggregateState>();
	auto &gstate = sink_state->Cast<PerfectHashAggregateGlobalState>();

	gstate.ht->Scan(state.ht_scan_position, chunk, gstate.bound);
	state.scanned_slots.store(state.ht_scan_position, std::memory_order_relaxed);

	if (chunk.size() > 0) {
		return SourceResultType::HAVE_MORE_OUTPUT;
	} else {
		return SourceResultType::FINISHED;
	}
}

InsertionOrderPreservingMap<std::string> PhysicalPerfectHashAggregate::ParamsToString() const {
	InsertionOrderPreservingMap<std::string> result;
	result["Groups"] = absl::StrJoin(groups, "\n", ExpressionNameFormatter());
	result["Aggregates"] = absl::StrJoin(aggregates, "\n", AggregateNameFormatter());
	SetEstimatedCardinality(result, estimated_cardinality);
	return result;
}

} // namespace duckdb
