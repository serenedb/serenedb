#include "server/execution/filter/secure_view.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/secure_view.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalSecureView &op) {
	D_ASSERT(op.children.size() == 1);
	auto &plan = CreatePlan(*op.children[0]);
	return Make<PhysicalSecureView>(plan, op.view_name, op.pushed_filters, op.EstimateCardinality(context),
	                                !op.propagate_statistics);
}

} // namespace duckdb
