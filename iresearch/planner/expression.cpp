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

#include "iresearch/planner/expression.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/parser/expression_util.hpp"
#include "iresearch/planner/expression/list.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"

namespace duckdb {

Expression::Expression(ExpressionType type, ExpressionClass expression_class,
                       LogicalType return_type)
  : BaseExpression(type, expression_class),
    return_type(std::move(return_type)) {}

std::unique_ptr<Expression> Expression::PreserveReturnType(
  const LogicalType& type, std::unique_ptr<Expression> replacement) {
  D_ASSERT(replacement);
  D_ASSERT(replacement->GetReturnType() == type);
  replacement->SetReturnType(type);
  return replacement;
}

Expression::~Expression() = default;

bool Expression::IsAggregate() const {
  return ExpressionIterator::AnyChild(
    *this, [](const Expression& child) { return child.IsAggregate(); });
}

bool Expression::IsWindow() const {
  return ExpressionIterator::AnyChild(
    *this, [](const Expression& child) { return child.IsWindow(); });
}

bool Expression::IsScalar() const {
  return ExpressionIterator::AllChild(
    *this, [](const Expression& child) { return child.IsScalar(); });
}

bool Expression::IsVolatile() const {
  return IsNodeVolatile() ||
         ExpressionIterator::AnyChild(
           *this, [](const Expression& child) { return child.IsVolatile(); });
}

bool Expression::IsConsistent() const {
  return ExpressionIterator::AllChild(
    *this, [](const Expression& child) { return child.IsConsistent(); });
}

bool Expression::IsScored() const {
  return rewrite_guard == RewriteGuard::SCORED ||
         ExpressionIterator::AnyChild(
           *this, [](const Expression& child) { return child.IsScored(); });
}

bool Expression::CanThrow() const {
  return ExpressionIterator::AnyChild(
    *this, [](const Expression& child) { return child.CanThrow(); });
}

bool Expression::RequiresOrderedExecution() const {
  return ExpressionIterator::AnyChild(*this, [](const Expression& child) {
    return child.RequiresOrderedExecution();
  });
}

bool Expression::IsParallelUnsafe() const {
  return ExpressionIterator::AnyChild(
    *this, [](const Expression& child) { return child.IsParallelUnsafe(); });
}

bool Expression::PropagatesNullValues() const {
  if (type == ExpressionType::OPERATOR_IS_NULL ||
      type == ExpressionType::OPERATOR_IS_NOT_NULL ||
      type == ExpressionType::COMPARE_NOT_DISTINCT_FROM ||
      type == ExpressionType::COMPARE_DISTINCT_FROM ||
      type == ExpressionType::CONJUNCTION_OR ||
      type == ExpressionType::CONJUNCTION_AND ||
      type == ExpressionType::OPERATOR_COALESCE ||
      type == ExpressionType::CASE_EXPR) {
    return false;
  }
  return ExpressionIterator::AllChild(*this, [](const Expression& child) {
    return child.PropagatesNullValues();
  });
}

bool Expression::IsNeverFoldable(ExpressionClass expression_class) {
  switch (expression_class) {
    case ExpressionClass::BOUND_AGGREGATE:
    case ExpressionClass::BOUND_COLUMN_REF:
    case ExpressionClass::BOUND_DEFAULT:
    case ExpressionClass::BOUND_LAMBDA_REF:
    case ExpressionClass::BOUND_PARAMETER:
    case ExpressionClass::BOUND_REF:
    case ExpressionClass::BOUND_SUBQUERY:
    case ExpressionClass::BOUND_UNNEST:
    case ExpressionClass::BOUND_WINDOW:
      return true;
    default:
      return false;
  }
}

bool Expression::IsFoldable() const {
  if (ExpressionIterator::AnyChild(*this, [](const Expression& child) {
        if (!IsNeverFoldable(child.GetExpressionClass())) {
          return false;
        }
        D_ASSERT(!child.IsFoldable());
        return true;
      })) {
    return false;
  }
  return ExpressionIterator::AllChild(
    *this, [](const Expression& child) { return child.IsFoldable(); });
}

bool Expression::HasParameter() const {
  return ExpressionIterator::AnyChild(
    *this, [](const Expression& child) { return child.HasParameter(); });
}

bool Expression::HasSubquery() const {
  return ExpressionIterator::AnyChild(
    *this, [](const Expression& child) { return child.HasSubquery(); });
}

hash_t Expression::Hash() const {
  return Hash([](const Expression& child) { return child.Hash(); });
}

absl::HashState Expression::HashNode(absl::HashState state) const {
  return absl::HashState::combine(std::move(state), type, return_type);
}

idx_t Expression::CountNodes(const idx_t limit) const {
  idx_t nodes = 1;
  if (nodes > limit) {
    return nodes;
  }
  ExpressionIterator::AnyChild(*this, [&](const Expression& child) {
    nodes += child.CountNodes(limit - nodes);
    return nodes > limit;
  });
  return nodes;
}

bool Expression::Equals(const std::unique_ptr<Expression>& left,
                        const std::unique_ptr<Expression>& right) {
  if (left.get() == right.get()) {
    return true;
  }
  if (!left || !right) {
    return false;
  }
  return left->Equals(*right);
}

bool Expression::ListEquals(
  const std::vector<std::unique_ptr<Expression>>& left,
  const std::vector<std::unique_ptr<Expression>>& right) {
  return ExpressionUtil::ListEquals(left, right);
}

void Expression::SetVerificationStats(std::unique_ptr<BaseStatistics> stats) {
  verification_stats = std::move(stats);
}

}  // namespace duckdb
