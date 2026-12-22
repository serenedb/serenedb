#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/set.hpp"
#include "server/execution/command/set.hpp"
#include "server/execution/command/set_variable.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalSet &op) {
	// Set a config setting.
	if (op.children.empty()) {
		return Make<PhysicalSet>(op.name, op.value, op.scope, op.estimated_cardinality);
	}

	// Set a variable.
	auto &plan = CreatePlan(*op.children[0]);
	auto &set_variable = Make<PhysicalSetVariable>(op.name, op.estimated_cardinality);
	set_variable.children.push_back(plan);
	return set_variable;
}

} // namespace duckdb
