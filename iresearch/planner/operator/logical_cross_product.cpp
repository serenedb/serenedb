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

#include "iresearch/planner/operator/logical_cross_product.hpp"

namespace duckdb {

LogicalCrossProduct::LogicalCrossProduct(std::unique_ptr<LogicalOperator> left,
                                         std::unique_ptr<LogicalOperator> right)
  : LogicalUnconditionalJoin(LogicalOperatorType::LOGICAL_CROSS_PRODUCT,
                             std::move(left), std::move(right)) {}

std::unique_ptr<LogicalOperator> LogicalCrossProduct::Create(
  std::unique_ptr<LogicalOperator> left,
  std::unique_ptr<LogicalOperator> right) {
  if (left->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
    return right;
  }
  if (right->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
    return left;
  }
  return std::make_unique<LogicalCrossProduct>(std::move(left),
                                               std::move(right));
}

}  // namespace duckdb
