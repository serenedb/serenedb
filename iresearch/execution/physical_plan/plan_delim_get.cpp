////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/execution/operator/scan/physical_column_data_scan.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_delim_get.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalDelimGet& op) {
  // Create a PhysicalChunkScan without an owned_collection.
  // We'll add the collection later.
  D_ASSERT(op.children.empty());
  return Make<PhysicalColumnDataScan>(op.types,
                                      PhysicalOperatorType::DELIM_SCAN,
                                      op.estimated_cardinality, nullptr);
}

}  // namespace duckdb
