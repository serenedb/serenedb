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

#include "iresearch/planner/bound_result_modifier.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/parser/expression_map.hpp"

namespace duckdb {

BoundResultModifier::BoundResultModifier(ResultModifierType type)
  : type(type) {}

BoundResultModifier::~BoundResultModifier() = default;

BoundOrderByNode::BoundOrderByNode(OrderType type, OrderByNullType null_order,
                                   std::unique_ptr<Expression> expression)
  : type(type), null_order(null_order), expression(std::move(expression)) {}
BoundOrderByNode::BoundOrderByNode(OrderType type, OrderByNullType null_order,
                                   std::unique_ptr<Expression> expression,
                                   std::unique_ptr<BaseStatistics> stats)
  : type(type),
    null_order(null_order),
    expression(std::move(expression)),
    stats(std::move(stats)) {}

BoundOrderByNode BoundOrderByNode::Copy() const {
  if (stats) {
    return BoundOrderByNode(type, null_order, expression->Copy(),
                            stats->ToUnique());
  } else {
    return BoundOrderByNode(type, null_order, expression->Copy());
  }
}

bool BoundOrderByNode::operator==(const BoundOrderByNode& other) const {
  return type == other.type && null_order == other.null_order &&
         expression->Equals(*other.expression);
}

absl::HashState BoundOrderByNode::HashModifiers(
  absl::HashState state, const std::vector<BoundOrderByNode>& orders) {
  for (auto& order : orders) {
    state =
      absl::HashState::combine(std::move(state), order.type, order.null_order);
  }
  return absl::HashState::combine(std::move(state), orders.size());
}

std::string BoundOrderByNode::GetOrderModifier() const {
  return absl::StrCat(
    type == OrderType::ASCENDING ? "ASC" : "DESC", " NULLS",
    null_order == OrderByNullType::NULLS_FIRST ? " FIRST" : " LAST");
}

std::string BoundOrderByNode::ToString() const {
  const auto order = [&]() -> std::string_view {
    switch (type) {
      case OrderType::ASCENDING:
        return " ASC";
      case OrderType::DESCENDING:
        return " DESC";
      default:
        return {};
    }
  }();
  const auto nulls = [&]() -> std::string_view {
    switch (null_order) {
      case OrderByNullType::NULLS_FIRST:
        return " NULLS FIRST";
      case OrderByNullType::NULLS_LAST:
        return " NULLS LAST";
      default:
        return {};
    }
  }();
  return absl::StrCat(expression->ToString(), order, nulls);
}

std::unique_ptr<BoundOrderModifier> BoundOrderModifier::Copy() const {
  auto result = std::make_unique<BoundOrderModifier>();
  for (auto& order : orders) {
    result->orders.push_back(order.Copy());
  }
  return result;
}

bool BoundOrderModifier::Equals(const BoundOrderModifier& left,
                                const BoundOrderModifier& right) {
  return left.orders == right.orders;
}

bool BoundOrderModifier::Equals(
  const std::unique_ptr<BoundOrderModifier>& left,
  const std::unique_ptr<BoundOrderModifier>& right) {
  if (left.get() == right.get()) {
    return true;
  }
  if (!left || !right) {
    return false;
  }
  return BoundOrderModifier::Equals(*left, *right);
}

bool BoundOrderModifier::Simplify(
  std::vector<BoundOrderByNode>& orders,
  const std::vector<std::unique_ptr<Expression>>& groups,
  optional_ptr<std::vector<GroupingSet>> grouping_sets) {
  // for each ORDER BY - check if it is actually necessary
  // expressions that are in the groups do not need to be ORDERED BY
  // `ORDER BY` on a group has no effect, because for each aggregate, the group
  // is unique similarly, we only need to ORDER BY each aggregate once
  expression_map_t<ProjectionIndex> group_expressions;
  expression_set_t seen_expressions;
  ProjectionIndex group_idx(0);
  for (auto& target : groups) {
    group_expressions.try_emplace(ExpressionKey(*target), group_idx++);
  }
  std::vector<BoundOrderByNode> new_order_nodes;
  for (auto& order_node : orders) {
    const ExpressionKey key(*order_node.expression);
    if (!seen_expressions.insert(key).second) {
      // we do not need to order by this node
      continue;
    }
    auto it = group_expressions.find(key);
    bool add_to_new_order = it == group_expressions.end();
    if (!add_to_new_order && grouping_sets) {
      auto group_idx = it->second;
      for (auto& grouping_set : *grouping_sets) {
        if (grouping_set.find(group_idx) == grouping_set.end()) {
          add_to_new_order = true;
          break;
        }
      }
    }
    if (add_to_new_order) {
      new_order_nodes.push_back(std::move(order_node));
    }
  }
  orders.swap(new_order_nodes);

  return orders.empty();  // NOLINT
}

bool BoundOrderModifier::Simplify(
  const std::vector<std::unique_ptr<Expression>>& groups,
  optional_ptr<std::vector<GroupingSet>> grouping_sets) {
  return Simplify(orders, groups, grouping_sets);
}

BoundLimitNode::BoundLimitNode(LimitNodeType type, idx_t constant_integer,
                               double constant_percentage,
                               std::unique_ptr<Expression> expression_p)
  : type(type),
    constant_integer(constant_integer),
    constant_percentage(constant_percentage),
    expression(std::move(expression_p)) {}

BoundLimitNode::BoundLimitNode() : type(LimitNodeType::UNSET) {}

BoundLimitNode::BoundLimitNode(int64_t constant_value)
  : type(LimitNodeType::CONSTANT_VALUE),
    constant_integer(NumericCast<idx_t>(constant_value)) {}

BoundLimitNode::BoundLimitNode(double percentage_value)
  : type(LimitNodeType::CONSTANT_PERCENTAGE),
    constant_percentage(percentage_value) {}

BoundLimitNode::BoundLimitNode(std::unique_ptr<Expression> expression_p,
                               bool is_percentage)
  : type(is_percentage ? LimitNodeType::EXPRESSION_PERCENTAGE
                       : LimitNodeType::EXPRESSION_VALUE),
    expression(std::move(expression_p)) {}

BoundLimitNode BoundLimitNode::ConstantValue(int64_t value) {
  return BoundLimitNode(value);
}

BoundLimitNode BoundLimitNode::ConstantPercentage(double percentage) {
  return BoundLimitNode(percentage);
}

BoundLimitNode BoundLimitNode::ExpressionValue(
  std::unique_ptr<Expression> expression) {
  return BoundLimitNode(std::move(expression), false);
}

BoundLimitNode BoundLimitNode::ExpressionPercentage(
  std::unique_ptr<Expression> expression) {
  return BoundLimitNode(std::move(expression), true);
}

idx_t BoundLimitNode::GetConstantValue() const {
  if (Type() != LimitNodeType::CONSTANT_VALUE) {
    throw InternalException(
      "BoundLimitNode::GetConstantValue called but limit is not a constant "
      "value");
  }
  return constant_integer;
}

double BoundLimitNode::GetConstantPercentage() const {
  if (Type() != LimitNodeType::CONSTANT_PERCENTAGE) {
    throw InternalException(
      "BoundLimitNode::GetConstantPercentage called but limit is not a "
      "constant percentage");
  }
  return constant_percentage;
}

const Expression& BoundLimitNode::GetValueExpression() const {
  if (Type() != LimitNodeType::EXPRESSION_VALUE) {
    throw InternalException(
      "BoundLimitNode::GetValueExpression called but limit is not an "
      "expression value");
  }
  return *expression;
}

const Expression& BoundLimitNode::GetPercentageExpression() const {
  if (Type() != LimitNodeType::EXPRESSION_PERCENTAGE) {
    throw InternalException(
      "BoundLimitNode::GetPercentageExpression called but limit is not an "
      "expression percentage");
  }
  return *expression;
}

BoundLimitModifier::BoundLimitModifier()
  : BoundResultModifier(ResultModifierType::LIMIT_MODIFIER) {}

BoundOrderModifier::BoundOrderModifier()
  : BoundResultModifier(ResultModifierType::ORDER_MODIFIER) {}

BoundDistinctModifier::BoundDistinctModifier()
  : BoundResultModifier(ResultModifierType::DISTINCT_MODIFIER) {}

}  // namespace duckdb
