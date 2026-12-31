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

#include <span>

#include "iresearch/types/statistics/base.hpp"
#include "server/parser/group_by_node.hpp"
#include "server/parser/result_modifier.hpp"
#include "server/planner/bound_statement.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

//! A ResultModifier
class BoundResultModifier {
 public:
  explicit BoundResultModifier(ResultModifierType type) : type(type) {}
  virtual ~BoundResultModifier() = default;

  ResultModifierType type;

 public:
  template<typename T>
  bool AllowsDownCast() const {
    return type == T::TYPE;
  }
};

struct BoundOrderByNode {
 public:
  static constexpr const ResultModifierType TYPE =
    ResultModifierType::ORDER_MODIFIER;

 public:
  BoundOrderByNode(OrderType type, OrderByNullType null_order,
                   std::unique_ptr<Expression> expression)
    : type(type), null_order(null_order), expression(std::move(expression)) {}
  BoundOrderByNode(OrderType type, OrderByNullType null_order,
                   std::unique_ptr<Expression> expression,
                   std::unique_ptr<BaseStatistics> stats)
    : type(type),
      null_order(null_order),
      expression(std::move(expression)),
      stats(std::move(stats)) {}

  OrderType type;
  OrderByNullType null_order;
  std::unique_ptr<Expression> expression;
  std::unique_ptr<BaseStatistics> stats;

 public:
  BoundOrderByNode Copy() const;
  bool operator==(const BoundOrderByNode& other) const;
  static void HashModifiers(absl::Hasher& hasher,
                            const std::vector<BoundOrderByNode>& orders);
  std::string GetOrderModifier() const;
  std::string ToString() const;

  void Serialize(Serializer& serializer) const;
  static BoundOrderByNode Deserialize(Deserializer& deserializer);
};

enum class LimitNodeType : uint8_t {
  UNSET = 0,
  CONSTANT_VALUE = 1,
  CONSTANT_PERCENTAGE = 2,
  EXPRESSION_VALUE = 3,
  EXPRESSION_PERCENTAGE = 4,
};

struct BoundLimitNode {
 public:
  BoundLimitNode() {}
  BoundLimitNode(LimitNodeType type, idx_t constant_integer,
                 double constant_percentage,
                 std::unique_ptr<Expression> expression_p)
    : type(type),
      constant_integer(constant_integer),
      constant_percentage(constant_percentage),
      expression(std::move(expression_p)) {}

 public:
  static BoundLimitNode ConstantValue(int64_t value) {
    return BoundLimitNode(value);
  }
  static BoundLimitNode ConstantPercentage(double percentage) {
    return BoundLimitNode(percentage);
  }
  static BoundLimitNode ExpressionValue(
    std::unique_ptr<Expression> expression) {
    return BoundLimitNode(std::move(expression), false);
  }
  static BoundLimitNode ExpressionPercentage(
    std::unique_ptr<Expression> expression) {
    return BoundLimitNode(std::move(expression), true);
  }

  LimitNodeType Type() const { return type; }

  //! Returns the constant value, only valid if Type() == CONSTANT_VALUE
  idx_t GetConstantValue() const;
  //! Returns the constant percentage, only valid if Type() ==
  //! CONSTANT_PERCENTAGE
  double GetConstantPercentage() const;
  //! Returns the constant percentage, only valid if Type() == EXPRESSION_VALUE
  const Expression& GetValueExpression() const;
  //! Returns the constant percentage, only valid if Type() ==
  //! EXPRESSION_PERCENTAGE
  const Expression& GetPercentageExpression() const;

  //! Returns a pointer to the expression - should only be used for
  //! limit-agnostic optimizations. Prefer using the methods above in other
  //! scenarios.
  std::unique_ptr<Expression>& GetExpression() { return expression; }
  const std::unique_ptr<Expression>& GetExpression() const {
    return expression;
  }

  BoundLimitNode Copy() const {
    return {type, constant_integer, constant_percentage,
            expression ? expression->Copy() : nullptr};
  }

  void Serialize(Serializer& serializer) const;

 private:
  LimitNodeType type = LimitNodeType::UNSET;
  //! Integer value, if value is a constant non-percentage
  idx_t constant_integer = 0;
  //! Percentage value, if value is a constant percentage
  double constant_percentage = -1;
  //! Expression in case node is not constant
  std::unique_ptr<Expression> expression;

 private:
  explicit BoundLimitNode(int64_t constant_value);
  explicit BoundLimitNode(double percentage_value)
    : type(LimitNodeType::CONSTANT_PERCENTAGE),
      constant_percentage(percentage_value) {}
  explicit BoundLimitNode(std::unique_ptr<Expression> expression_p,
                          bool is_percentage)
    : type(is_percentage ? LimitNodeType::EXPRESSION_PERCENTAGE
                         : LimitNodeType::EXPRESSION_VALUE),
      expression(std::move(expression_p)) {}
};

class BoundLimitModifier : public BoundResultModifier {
 public:
  static constexpr const ResultModifierType TYPE =
    ResultModifierType::LIMIT_MODIFIER;

 public:
  BoundLimitModifier()
    : BoundResultModifier(ResultModifierType::LIMIT_MODIFIER) {}

  //! LIMIT
  BoundLimitNode limit_val;
  //! OFFSET
  BoundLimitNode offset_val;
};

class BoundOrderModifier : public BoundResultModifier {
 public:
  static constexpr const ResultModifierType TYPE =
    ResultModifierType::ORDER_MODIFIER;

 public:
  BoundOrderModifier()
    : BoundResultModifier(ResultModifierType::ORDER_MODIFIER) {}

  //! List of order nodes
  std::vector<BoundOrderByNode> orders;

  std::unique_ptr<BoundOrderModifier> Copy() const;
  static bool Equals(const BoundOrderModifier& left,
                     const BoundOrderModifier& right);
  static bool Equals(const std::unique_ptr<BoundOrderModifier>& left,
                     const std::unique_ptr<BoundOrderModifier>& right);

  void Serialize(Serializer& serializer) const;
  static std::unique_ptr<BoundOrderModifier> Deserialize(
    Deserializer& deserializer);

  //! Remove unneeded/duplicate order elements.
  //! Returns true of orders is not empty.
  static bool Simplify(std::vector<BoundOrderByNode>& orders,
                       std::span<const std::unique_ptr<Expression>> groups,
                       optional_ptr<std::vector<GroupingSet>> grouping_sets);
  bool Simplify(std::span<const std::unique_ptr<Expression>> groups,
                optional_ptr<std::vector<GroupingSet>> grouping_sets) {
    return Simplify(orders, groups, grouping_sets);
  }
};

enum class DistinctType : uint8_t {
  DISTINCT = 0,
  DISTINCT_ON = 1,
};

class BoundDistinctModifier : public BoundResultModifier {
 public:
  static constexpr const ResultModifierType TYPE =
    ResultModifierType::DISTINCT_MODIFIER;

 public:
  BoundDistinctModifier()
    : BoundResultModifier(ResultModifierType::DISTINCT_MODIFIER) {}

  //! Whether or not this is a DISTINCT or DISTINCT ON
  DistinctType distinct_type;
  //! list of distinct on targets
  std::vector<std::unique_ptr<Expression>> target_distincts;
};

}  // namespace duckdb
