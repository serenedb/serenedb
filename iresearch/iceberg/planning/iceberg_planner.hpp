//===----------------------------------------------------------------------===//
//                         DuckDB
//
// planning/iceberg_planner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/planner_pass.hpp"

namespace duckdb {

class IcebergPlannerRoutine {
public:
	void VisitOperator(LogicalOperator &op);

private:
	void VisitScan(LogicalOperator &op);
};

class IcebergPlanner {
public:
	static void PostBind(PlannerPassInput &input, BoundStatement &statement);
};

} // namespace duckdb
