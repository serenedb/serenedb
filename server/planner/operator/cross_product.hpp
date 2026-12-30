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

#include "server/planner/operator/unconditional_join.hpp"

namespace duckdb {

//! LogicalCrossProduct represents a cross product between two relations
class LogicalCrossProduct : public LogicalUnconditionalJoin {
  LogicalCrossProduct()
    : LogicalUnconditionalJoin(LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {}

 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_CROSS_PRODUCT;

 public:
  LogicalCrossProduct(std::unique_ptr<LogicalOperator> left,
                      std::unique_ptr<LogicalOperator> right)
    : LogicalUnconditionalJoin(LogicalOperatorType::LOGICAL_CROSS_PRODUCT,
                               std::move(left), std::move(right)) {}

 public:
  static std::unique_ptr<LogicalOperator> Create(
    std::unique_ptr<LogicalOperator> left,
    std::unique_ptr<LogicalOperator> right);

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;
};

}  // namespace duckdb
