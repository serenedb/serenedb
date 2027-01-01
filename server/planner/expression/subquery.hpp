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

#include "server/parser/expression/subquery_type.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/bound_query_node.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

//! What the query around a subquery makes of the answer NULL: a condition reads
//! it as false, and below a NOT as true
enum class NullAnswer : uint8_t {
  Kept,
  ReadAsFalse,
  ReadAsTrue,
};

class BoundSubqueryExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_SUBQUERY;

 public:
  explicit BoundSubqueryExpression(LogicalType return_type)
    : Expression(ExpressionType::SUBQUERY, ExpressionClass::BOUND_SUBQUERY,
                 std::move(return_type)) {}

  bool IsCorrelated() const { return !binder->correlated_columns.empty(); }
  bool IsPerCall() const { return per_call; }
  void SetPerCall() { per_call = true; }
  NullAnswer GetNullAnswer() const { return null_answer; }
  void SetNullAnswer(NullAnswer answer) { null_answer = answer; }

 public:
  const std::shared_ptr<Binder>& GetBinder() const { return binder; }
  std::shared_ptr<Binder>& GetBinderMutable() { return binder; }
  const BoundStatement& Subquery() const { return subquery; }
  BoundStatement& SubqueryMutable() { return subquery; }
  SubqueryType GetSubqueryType() const { return subquery_type; }
  SubqueryType& SubqueryTypeMutable() { return subquery_type; }
  const std::vector<std::unique_ptr<Expression>>& GetChildren() const {
    return children;
  }
  std::vector<std::unique_ptr<Expression>>& GetChildrenMutable() {
    return children;
  }
  const std::vector<LogicalType>& GetChildTypes() const { return child_types; }
  std::vector<LogicalType>& ChildTypesMutable() { return child_types; }
  const std::vector<LogicalType>& GetChildTargets() const {
    return child_targets;
  }
  std::vector<LogicalType>& ChildTargetsMutable() { return child_targets; }
  ExpressionType ComparisonType() const { return comparison_type; }
  ExpressionType& ComparisonTypeMutable() { return comparison_type; }
  bool HasSubquery() const override { return true; }
  bool IsScalar() const override { return false; }
  bool IsNodeVolatile() const override {
    return subquery.plan && subquery.plan->HasVolatileExpressions();
  }
  std::string ToString() const override { return "SUBQUERY"; }

  bool Equals(const BaseExpression& other) const override;

  std::unique_ptr<Expression> Copy() const override;

  bool PropagatesNullValues() const override;

 private:
  //! The binder used to bind the subquery node
  std::shared_ptr<Binder> binder;
  //! The bound subquery node
  BoundStatement subquery;
  //! The subquery type
  SubqueryType subquery_type;
  //! The comparison type of the child expression with the subquery (in case of
  //! ANY, ALL operators)
  ExpressionType comparison_type;
  bool per_call = false;
  NullAnswer null_answer = NullAnswer::Kept;
  //! the child expressions to compare with (in case of IN, ANY, ALL operators)
  std::vector<std::unique_ptr<Expression>> children;
  //! The LogicalTypes of the subquery result. Only used for ANY expressions.
  std::vector<LogicalType> child_types;
  //! The target LogicalType of the subquery result (i.e. to which type it
  //! should be casted, if child_type <> child_target). Only used for ANY
  //! expressions.
  std::vector<LogicalType> child_targets;
};

}  // namespace duckdb
