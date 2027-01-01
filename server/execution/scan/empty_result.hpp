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

#pragma once

#include "server/execution/operator.hpp"

namespace duckdb {

class PhysicalEmptyResult : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::EMPTY_RESULT;

 public:
  explicit PhysicalEmptyResult(PhysicalPlan& physical_plan,
                               std::vector<LogicalType> types,
                               idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EMPTY_RESULT,
                       std::move(types), estimated_cardinality) {}

 public:
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override {
    return SourceResultType::FINISHED;
  }

  bool IsSource() const override { return true; }

  bool SupportsPartitioning(
    const OperatorPartitionInfo& partition_info) const override {
    return true;
  }
};

}  // namespace duckdb
