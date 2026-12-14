#include "iresearch/catalog/catalog.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_alter.hpp"
#include "iresearch/execution/operator/schema/physical_alter.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalAlter &op) {
	if (op.children.empty()) {
		return Make<PhysicalAlter>(std::move(op.info), op.estimated_cardinality);
	}
	D_ASSERT(op.children.size() == 1);
	auto &plan = CreatePlan(*op.children[0]);
	auto &catalog = Catalog::GetDDLCatalog(context, op.info->GetCatalogType(), op.info->GetQualifiedName().Catalog());
	return catalog.PlanAlter(context, *this, op, plan);
}

} // namespace duckdb
