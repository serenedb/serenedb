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

#pragma once

#include "iresearch/execution/physical_operator.hpp"

namespace duckdb {

class PhysicalDummyScan : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::DUMMY_SCAN;

 public:
  explicit PhysicalDummyScan(PhysicalPlan& physical_plan,
                             std::vector<LogicalType> types,
                             idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::DUMMY_SCAN,
                       std::move(types), estimated_cardinality) {}

 public:
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return true; }
};

}  // namespace duckdb
