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

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

//! JoinCondition represents a left-right comparison join condition
struct JoinCondition {
 public:
  JoinCondition(std::unique_ptr<Expression> lhs,
                std::unique_ptr<Expression> rhs, ExpressionType comparison)
    : left(std::move(lhs)), right(std::move(rhs)), comparison(comparison) {}

  explicit JoinCondition(std::unique_ptr<Expression> join_condition)
    : left(std::move(join_condition)), comparison(ExpressionType::INVALID) {}

  JoinCondition() : comparison(ExpressionType::INVALID) {}

  bool IsComparison() const { return comparison != ExpressionType::INVALID; }

  bool IsEquality() const { return IsEqualityComparison(comparison); }

  JoinCondition Copy() const;

  Expression& GetLHS() {
    if (!IsComparison()) {
      throw InternalException(
        "GetLHS used on a JoinCondition that is not a left/right comparison");
    }
    return *left;
  }

  const Expression& GetLHS() const {
    if (!IsComparison()) {
      throw InternalException(
        "GetLHS used on a JoinCondition that is not a left/right comparison");
    }
    return *left;
  }

  Expression& GetRHS() {
    if (!IsComparison()) {
      throw InternalException(
        "GetRHS used on a JoinCondition that is not a left/right comparison");
    }
    return *right;
  }

  const Expression& GetRHS() const {
    if (!IsComparison()) {
      throw InternalException(
        "GetRHS used on a JoinCondition that is not a left/right comparison");
    }
    return *right;
  }

  ExpressionType GetComparisonType() const {
    if (!IsComparison()) {
      throw InternalException(
        "GetComparisonType used on a JoinCondition that is not a left/right "
        "comparison");
    }
    return comparison;
  }

  void Swap() {
    if (!IsComparison()) {
      throw InternalException(
        "Swap used on a JoinCondition that is not a left/right comparison");
    }
    std::swap(left, right);
    comparison = FlipComparisonExpression(comparison);
    std::swap(left_stats, right_stats);
  }

  std::unique_ptr<Expression>& LeftReference() {
    if (!IsComparison()) {
      throw InternalException(
        "LeftReference used on a JoinCondition that is not a left/right "
        "comparison");
    }
    return left;
  }
  const std::unique_ptr<Expression>& LeftReference() const {
    if (!IsComparison()) {
      throw InternalException(
        "LeftReference used on a JoinCondition that is not a left/right "
        "comparison");
    }
    return left;
  }

  std::unique_ptr<Expression>& RightReference() {
    if (!IsComparison()) {
      throw InternalException(
        "RightReference used on a JoinCondition that is not a left/right "
        "comparison");
    }
    return right;
  }
  const std::unique_ptr<Expression>& RightReference() const {
    if (!IsComparison()) {
      throw InternalException(
        "RightReference used on a JoinCondition that is not a left/right "
        "comparison");
    }
    return right;
  }

  Expression& GetJoinExpression() {
    if (IsComparison()) {
      throw InternalException(
        "GetJoinExpression used on a JoinCondition that is a comparison");
    }
    return *left;
  }

  const Expression& GetJoinExpression() const {
    if (IsComparison()) {
      throw InternalException(
        "GetJoinExpression used on a JoinCondition that is a comparison");
    }
    return *left;
  }

  std::unique_ptr<Expression>& JoinExpressionReference() {
    if (IsComparison()) {
      throw InternalException(
        "JoinExpressionReference used on a JoinCondition that is a comparison");
    }
    return left;
  }

  const std::unique_ptr<Expression>& JoinExpressionReference() const {
    if (IsComparison()) {
      throw InternalException(
        "JoinExpressionReference used on a JoinCondition that is a comparison");
    }
    return left;
  }

  const std::unique_ptr<BaseStatistics>& GetLeftStats() const {
    if (!IsComparison()) {
      throw InternalException(
        "GetLeftStats used on a JoinCondition that is not a left/right "
        "comparison");
    }
    return left_stats;
  }

  void SetLeftStats(std::unique_ptr<BaseStatistics>&& new_stats) {
    if (!IsComparison()) {
      throw InternalException(
        "SetLeftStats used on a JoinCondition that is not a left/right "
        "comparison");
    }
    left_stats = std::move(new_stats);
  }

  const std::unique_ptr<BaseStatistics>& GetRightStats() const {
    if (!IsComparison()) {
      throw InternalException(
        "GetRightStats used on a JoinCondition that is not a left/right "
        "comparison");
    }
    return right_stats;
  }

  void SetRightStats(std::unique_ptr<BaseStatistics>&& new_stats) {
    if (!IsComparison()) {
      throw InternalException(
        "SetRightStats used on a JoinCondition that is not a left/right "
        "comparison");
    }
    right_stats = std::move(new_stats);
  }

  const std::unique_ptr<BaseStatistics>& GetExpressionStats() const {
    if (IsComparison()) {
      throw InternalException(
        "GetExpressionStats used on a JoinCondition that is a comparison");
    }
    return left_stats;
  }

  void SetExpressionStats(std::unique_ptr<BaseStatistics>&& new_stats) {
    if (!IsComparison()) {
      throw InternalException(
        "SetExpressionStats used on a JoinCondition that is a comparison");
    }
    left_stats = std::move(new_stats);
  }

  //! Turns the JoinCondition into an expression; note that this destroys the
  //! JoinCondition as the expression inherits the left/right expressions
  static std::unique_ptr<Expression> CreateExpression(JoinCondition cond);
  static std::unique_ptr<Expression> CreateExpression(
    std::vector<JoinCondition> conditions);

  void Serialize(Serializer& serializer) const;

 private:
  std::unique_ptr<Expression> left;
  std::unique_ptr<Expression> right;
  ExpressionType comparison;

  //! Optional statistics
  std::unique_ptr<BaseStatistics> left_stats;
  std::unique_ptr<BaseStatistics> right_stats;
};

class JoinSide {
 public:
  enum JoinValue : uint8_t {
    NONE,
    LEFT,
    RIGHT,
    BOTH,
  };

  JoinSide() = default;
  constexpr JoinSide(JoinValue val)
    : value(val) {  // NOLINT: Allow implicit conversion from `join_value`
  }

  bool operator==(const JoinSide& other) const = default;

  static JoinSide CombineJoinSide(JoinSide left, JoinSide right);
  static JoinSide GetJoinSide(
    TableIndex table_binding,
    const irs::containers::FlatHashSet<TableIndex>& left_bindings,
    const irs::containers::FlatHashSet<TableIndex>& right_bindings);
  static JoinSide GetJoinSide(
    const Expression& expression,
    const irs::containers::FlatHashSet<TableIndex>& left_bindings,
    const irs::containers::FlatHashSet<TableIndex>& right_bindings);
  //! Like GetJoinSide, but treats references outside the current join as NONE.
  static JoinSide GetCurrentJoinSide(
    const Expression& expression,
    const irs::containers::FlatHashSet<TableIndex>& left_bindings,
    const irs::containers::FlatHashSet<TableIndex>& right_bindings);
  static JoinSide GetJoinSide(
    const irs::containers::FlatHashSet<TableIndex>& bindings,
    const irs::containers::FlatHashSet<TableIndex>& left_bindings,
    const irs::containers::FlatHashSet<TableIndex>& right_bindings);

 private:
  JoinValue value;
};

}  // namespace duckdb
