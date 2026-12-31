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
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("GetLHS used on a JoinCondition that is not a "
                              "left/right comparison"));
    }
    return *left;
  }

  const Expression& GetLHS() const {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("GetLHS used on a JoinCondition that is not a "
                              "left/right comparison"));
    }
    return *left;
  }

  Expression& GetRHS() {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("GetRHS used on a JoinCondition that is not a "
                              "left/right comparison"));
    }
    return *right;
  }

  const Expression& GetRHS() const {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("GetRHS used on a JoinCondition that is not a "
                              "left/right comparison"));
    }
    return *right;
  }

  ExpressionType GetComparisonType() const {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("GetComparisonType used on a JoinCondition that "
                              "is not a left/right comparison"));
    }
    return comparison;
  }

  void Swap() {
    if (!IsComparison()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Swap used on a JoinCondition that is not a left/right comparison"));
    }
    std::swap(left, right);
    comparison = FlipComparisonExpression(comparison);
    std::swap(left_stats, right_stats);
  }

  std::unique_ptr<Expression>& LeftReference() {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("LeftReference used on a JoinCondition that is "
                              "not a left/right comparison"));
    }
    return left;
  }
  const std::unique_ptr<Expression>& LeftReference() const {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("LeftReference used on a JoinCondition that is "
                              "not a left/right comparison"));
    }
    return left;
  }

  std::unique_ptr<Expression>& RightReference() {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("RightReference used on a JoinCondition that is "
                              "not a left/right comparison"));
    }
    return right;
  }
  const std::unique_ptr<Expression>& RightReference() const {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("RightReference used on a JoinCondition that is "
                              "not a left/right comparison"));
    }
    return right;
  }

  Expression& GetJoinExpression() {
    if (IsComparison()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "GetJoinExpression used on a JoinCondition that is a comparison"));
    }
    return *left;
  }

  const Expression& GetJoinExpression() const {
    if (IsComparison()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "GetJoinExpression used on a JoinCondition that is a comparison"));
    }
    return *left;
  }

  std::unique_ptr<Expression>& JoinExpressionReference() {
    if (IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("JoinExpressionReference used on a JoinCondition "
                              "that is a comparison"));
    }
    return left;
  }

  const std::unique_ptr<Expression>& JoinExpressionReference() const {
    if (IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("JoinExpressionReference used on a JoinCondition "
                              "that is a comparison"));
    }
    return left;
  }

  const std::unique_ptr<BaseStatistics>& GetLeftStats() const {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("GetLeftStats used on a JoinCondition that is "
                              "not a left/right comparison"));
    }
    return left_stats;
  }

  void SetLeftStats(std::unique_ptr<BaseStatistics>&& new_stats) {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("SetLeftStats used on a JoinCondition that is "
                              "not a left/right comparison"));
    }
    left_stats = std::move(new_stats);
  }

  const std::unique_ptr<BaseStatistics>& GetRightStats() const {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("GetRightStats used on a JoinCondition that is "
                              "not a left/right comparison"));
    }
    return right_stats;
  }

  void SetRightStats(std::unique_ptr<BaseStatistics>&& new_stats) {
    if (!IsComparison()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("SetRightStats used on a JoinCondition that is "
                              "not a left/right comparison"));
    }
    right_stats = std::move(new_stats);
  }

  const std::unique_ptr<BaseStatistics>& GetExpressionStats() const {
    if (IsComparison()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "GetExpressionStats used on a JoinCondition that is a comparison"));
    }
    return left_stats;
  }

  void SetExpressionStats(std::unique_ptr<BaseStatistics>&& new_stats) {
    if (!IsComparison()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "SetExpressionStats used on a JoinCondition that is a comparison"));
    }
    left_stats = std::move(new_stats);
  }

  //! Turns the JoinCondition into an expression; note that this destroys the
  //! JoinCondition as the expression inherits the left/right expressions
  static std::unique_ptr<Expression> CreateExpression(JoinCondition cond);
  static std::unique_ptr<Expression> CreateExpression(
    std::vector<JoinCondition> conditions);
  static JoinCondition FromComparison(Expression& comparison);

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
