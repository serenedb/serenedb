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

#include "server/parser/parsed_expression.hpp"
#include "server/planner/operator/join.hpp"

namespace duckdb {

//! LogicalAnyJoin represents a join with an arbitrary expression as
//! JoinCondition
class LogicalAnyJoin : public LogicalJoin {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_ANY_JOIN;

 public:
  explicit LogicalAnyJoin(JoinType type)
    : LogicalJoin(type, LogicalOperatorType::LOGICAL_ANY_JOIN) {}
  //! Convert a stable, non-volatile ANY join into a comparison join when
  //! possible.
  static void TrySpecialize(std::unique_ptr<LogicalOperator>& op);

  //! The JoinCondition on which this join is performed
  std::unique_ptr<Expression> condition;

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;
};

}  // namespace duckdb
