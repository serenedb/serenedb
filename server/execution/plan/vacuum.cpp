#include "server/execution/command/vacuum.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/vacuum.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalVacuum &op) {
	return Make<PhysicalVacuum>(irs::utils::downCast<VacuumInfo>(std::move(op.info)), op.catalog, op.target,
	                            op.estimated_cardinality);
}

} // namespace duckdb
