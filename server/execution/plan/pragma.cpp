////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/execution/command/pragma.hpp"

#include "server/execution/plan/generator.hpp"
#include "server/planner/operator/pragma.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalPragma& op) {
  return Make<PhysicalPragma>(std::move(op.info), op.estimated_cardinality);
}

}  // namespace duckdb
