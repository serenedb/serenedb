#include "iresearch/common/operator/add.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/aggregate/physical_limited_distinct.hpp"
#include "iresearch/execution/operator/helper/physical_limit.hpp"
#include "iresearch/execution/operator/helper/physical_streaming_limit.hpp"
#include "iresearch/execution/operator/helper/physical_limit_percent.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/operator/scan/physical_table_scan.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_order.hpp"

namespace duckdb {

static optional_ptr<PhysicalTableScan> FindUnfilteredScan(PhysicalOperator &plan) {
	std::reference_wrapper<PhysicalOperator> current = plan;
	while (current.get().type == PhysicalOperatorType::PROJECTION) {
		current = current.get().children[0];
	}
	if (current.get().type != PhysicalOperatorType::TABLE_SCAN) {
		return nullptr;
	}
	auto &scan = current.get().Cast<PhysicalTableScan>();
	if (scan.table_filters && scan.table_filters->HasFilters()) {
		return nullptr;
	}
	return scan;
}

bool UseBatchLimit(PhysicalOperator &child_node, BoundLimitNode &limit_val, BoundLimitNode &offset_val) {
#ifdef DUCKDB_ALTERNATIVE_VERIFY
	return true;
#else
	// we only want to use the batch limit when we are executing a complex query (e.g. involving a filter or join)
	// if we are doing a limit over a table scan we are otherwise scanning a lot of rows just to throw them away
	if (FindUnfilteredScan(child_node)) {
		return false;
	}
	// we only use batch limit when we are computing a small amount of values
	// as the batch limit materializes this many rows PER thread
	static constexpr const idx_t BATCH_LIMIT_THRESHOLD = 10000;

	if (limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
		return false;
	}
	if (offset_val.Type() == LimitNodeType::EXPRESSION_VALUE) {
		return false;
	}
	idx_t total_offset = limit_val.GetConstantValue();
	if (offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
		total_offset += offset_val.GetConstantValue();
	}
	return total_offset <= BATCH_LIMIT_THRESHOLD;
#endif
}

static optional_idx GetLimit(BoundLimitNode &limit_val, BoundLimitNode &offset_val) {
	if (limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
		return optional_idx();
	}
	if (offset_val.Type() != LimitNodeType::CONSTANT_VALUE && offset_val.Type() != LimitNodeType::UNSET) {
		return optional_idx();
	}

	idx_t total = limit_val.GetConstantValue();
	if (offset_val.Type() == LimitNodeType::CONSTANT_VALUE &&
	    !TryAddOperator::Operation(total, offset_val.GetConstantValue(), total)) {
		return optional_idx();
	}
	return optional_idx(total);
}

static bool CanUseLimitedDistinct(const PhysicalHashAggregate &hash_aggregate) {
	if (hash_aggregate.grouped_aggregate_data.groups.empty()) {
		return false;
	}
	if (hash_aggregate.grouping_sets.size() != 1) {
		return false;
	}
	if (!hash_aggregate.grouped_aggregate_data.GetGroupingFunctions().empty()) {
		return false;
	}
	if (!hash_aggregate.grouped_aggregate_data.aggregates.empty()) {
		return false;
	}
	if (hash_aggregate.groupings[0].ReturnsTopGroups()) {
		return false;
	}
	return true;
}

static bool BoundBeatsHashing(ClientContext &context, const idx_t limit, const idx_t rows) {
	static constexpr idx_t ROWS_PER_GROUP = 128;
	static constexpr idx_t ROWS_PER_GROUP_OF_THREAD = 32;
	return limit <= STANDARD_VECTOR_SIZE ||
	       limit <= rows / (ROWS_PER_GROUP + ROWS_PER_GROUP_OF_THREAD * TaskScheduler::QueryThreads(context));
}

static void TrySetGroupLimit(ClientContext &context, PhysicalOperator &plan, idx_t limit) {
	auto aggregate = PhysicalHashAggregate::GetLimitable(plan);
	if (!aggregate) {
		return;
	}
	auto &data = aggregate->grouped_aggregate_data;
	auto &group_limit = data.group_limit;
	if (!group_limit.limit.IsValid() &&
	    !GroupedAggregateData::LimitCutsGroups(context, limit, aggregate->estimated_cardinality, true)) {
		return;
	}
	group_limit.limit = limit;
	const auto rows = aggregate->children[0].get().estimated_cardinality;
	const auto has_order = group_limit.filter || (BoundBeatsHashing(context, limit, rows) &&
	                                              !GroupedAggregateData::HasNestedKeys(data.groups));
	if (limit != 0 && has_order && !aggregate->TryFuseTopN(context, false, 0) && group_limit.columns.empty()) {
		group_limit.columns.push_back(0);
	}
}

static PhysicalOperator &CreateLimitedDistinct(PhysicalPlanGenerator &generator, PhysicalHashAggregate &hash_aggregate,
                                               idx_t limit) {
	D_ASSERT(hash_aggregate.children.size() == 1);
	auto &limited = generator.Make<PhysicalLimitedDistinct>(
	    hash_aggregate.types, std::move(hash_aggregate.grouped_aggregate_data.groups),
	    std::move(hash_aggregate.grouped_aggregate_data.aggregates), limit, hash_aggregate.estimated_cardinality);
	limited.children.push_back(hash_aggregate.children[0]);
	return limited;
}

static PhysicalOperator *TryCreateLimitedDistinct(PhysicalPlanGenerator &generator, PhysicalOperator &plan,
                                                  idx_t limit) {
	if (plan.type == PhysicalOperatorType::HASH_GROUP_BY) {
		auto &hash_aggregate = plan.Cast<PhysicalHashAggregate>();
		if (!CanUseLimitedDistinct(hash_aggregate)) {
			return nullptr;
		}
		return &CreateLimitedDistinct(generator, hash_aggregate, limit);
	}
	if (plan.type != PhysicalOperatorType::PROJECTION) {
		return nullptr;
	}

	auto &projection = plan.Cast<PhysicalProjection>();
	if (projection.children.size() != 1) {
		return nullptr;
	}
	auto &child = projection.children[0].get();
	if (child.type != PhysicalOperatorType::HASH_GROUP_BY) {
		return nullptr;
	}

	auto &hash_aggregate = child.Cast<PhysicalHashAggregate>();
	if (!CanUseLimitedDistinct(hash_aggregate)) {
		return nullptr;
	}

	auto &limited = CreateLimitedDistinct(generator, hash_aggregate, limit);
	auto &new_projection = generator.Make<PhysicalProjection>(projection.types, std::move(projection.select_list),
	                                                          projection.estimated_cardinality);
	new_projection.children.push_back(limited);
	return &new_projection;
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalLimit &op) {
	D_ASSERT(op.children.size() == 1);
	if (op.children[0]->type == LogicalOperatorType::LOGICAL_ORDER_BY) {
		auto &order = op.children[0]->Cast<LogicalOrder>();
		if (auto consumed = TryConsumeTopN(*order.children[0], order.orders.size(), order.projection_map, op.limit_val,
		                                   op.offset_val)) {
			return *consumed;
		}
	}
	auto &plan = CreatePlan(*op.children[0]);
	auto *limit_child = &plan;
	auto total_limit = GetLimit(op.limit_val, op.offset_val);
	if (op.offset_val.Type() != LimitNodeType::UNSET && !PreserveInsertionOrder(plan)) {
		context.WarnUser("OFFSET is applied to a query whose row order is not guaranteed - the result may "
		                 "differ between runs. This happens when the query contains order-breaking operators (e.g. "
		                 "hash joins or aggregations), reads from a source that does not preserve order, or when "
		                 "preserve_insertion_order=false. Add an ORDER BY to make the result deterministic.");
	}
	if (total_limit.IsValid()) {
		if (auto scan = FindUnfilteredScan(plan)) {
			scan->row_limit = total_limit;
		}
		// Create the child plan first, then rewrite safe DISTINCT/GROUP BY hash aggregates into LIMITED_DISTINCT.
		// The LIMIT node still stays on top to enforce the actual LIMIT/OFFSET semantics.
		auto *limited_plan = total_limit.GetIndex() <= GroupedAggregateData::MAXIMUM_UNPARTITIONED_GROUPS
		                         ? TryCreateLimitedDistinct(*this, plan, total_limit.GetIndex())
		                         : nullptr;
		if (limited_plan) {
			limit_child = limited_plan;
		} else {
			TrySetGroupLimit(context, plan, total_limit.GetIndex());
		}
	}

	switch (op.limit_val.Type()) {
	case LimitNodeType::EXPRESSION_PERCENTAGE:
	case LimitNodeType::CONSTANT_PERCENTAGE: {
		auto &limit = Make<PhysicalLimitPercent>(op.types, std::move(op.limit_val), std::move(op.offset_val),
		                                         op.estimated_cardinality);
		limit.children.push_back(plan);
		return limit;
	}
	default: {
		if (!PreserveInsertionOrder(*limit_child)) {
			// use parallel streaming limit if insertion order is not important
			auto &limit = Make<PhysicalStreamingLimit>(op.types, std::move(op.limit_val), std::move(op.offset_val),
			                                           op.estimated_cardinality, true);
			limit.children.push_back(*limit_child);
			return limit;
		}

		// maintaining insertion order is important
		if (UseBatchIndex(*limit_child) && UseBatchLimit(*limit_child, op.limit_val, op.offset_val)) {
			// source supports batch index: use parallel batch limit
			auto &limit = Make<PhysicalLimit>(op.types, std::move(op.limit_val), std::move(op.offset_val),
			                                  op.estimated_cardinality);
			limit.children.push_back(*limit_child);
			return limit;
		}

		// source does not support batch index: use a non-parallel streaming limit
		auto &limit = Make<PhysicalStreamingLimit>(op.types, std::move(op.limit_val), std::move(op.offset_val),
		                                           op.estimated_cardinality, false);
		limit.children.push_back(*limit_child);
		return limit;
	}
	}
}

} // namespace duckdb
