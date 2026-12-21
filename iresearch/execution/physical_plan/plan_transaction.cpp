#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_transaction.hpp"
#include "iresearch/execution/operator/helper/physical_transaction.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalTransaction &op) {
	auto &transaction = Make<PhysicalTransaction>(std::move(op.info), op.estimated_cardinality);
	for (auto &child : op.children) {
		transaction.children.emplace_back(CreatePlan(*child));
	}
	return transaction;
}

} // namespace duckdb
