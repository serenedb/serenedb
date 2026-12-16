#include "iresearch/execution/operator/helper/physical_vacuum.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/logical_vacuum.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalVacuum &op) {
	return Make<PhysicalVacuum>(irs::utils::downCast<VacuumInfo>(std::move(op.info)), op.catalog, op.target,
	                            op.estimated_cardinality);
}

} // namespace duckdb
