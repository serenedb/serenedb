#include "server/execution/join/blockwise_nl_join.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/any_join.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalAnyJoin &op) {
	// Visit the child nodes.
	D_ASSERT(op.children.size() == 2);
	D_ASSERT(op.condition);
	auto &left = CreatePlan(*op.children[0]);
	auto &right = CreatePlan(*op.children[1]);

	// Create the blockwise NL join, which emits full child layouts.
	auto pruned = ExtractPrunedJoinProjection(op, left, right, true, true);
	auto &join =
	    Make<PhysicalBlockwiseNLJoin>(op, left, right, std::move(op.condition), op.join_type, op.estimated_cardinality);
	return RestorePrunedJoinProjection(op, join, std::move(pruned));
}

} // namespace duckdb
