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

#include "server/planner/expression/window.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <span>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/serialization.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression_binder/base_select.hpp"

namespace duckdb {

BoundWindowExpression::BoundWindowExpression(
  LogicalType return_type, std::unique_ptr<BoundAggregateFunction> aggregate,
  std::unique_ptr<BoundWindowFunction> window,
  std::unique_ptr<FunctionData> bind_info)
  : Expression(window ? window->window_enum : ExpressionType::WINDOW_AGGREGATE,
               ExpressionClass::BOUND_WINDOW, std::move(return_type)),
    aggregate(std::move(aggregate)),
    window(std::move(window)),
    bind_info(std::move(bind_info)) {}

static bool IsPeerBoundary(const WindowBoundary boundary) {
  return boundary == WindowBoundary::CURRENT_ROW_RANGE ||
         boundary == WindowBoundary::CURRENT_ROW_GROUPS;
}

bool BoundWindowExpression::FramesStartWithPartitions() const {
  return exclude_clause == WindowExcludeMode::NO_OTHER &&
         (start == WindowBoundary::UNBOUNDED_PRECEDING ||
          (orders.empty() && IsPeerBoundary(start)));
}

bool BoundWindowExpression::FramesArePartitions() const {
  return FramesStartWithPartitions() &&
         (end == WindowBoundary::UNBOUNDED_FOLLOWING ||
          (orders.empty() && IsPeerBoundary(end)));
}

bool BoundWindowExpression::ArgumentsDecide(
  const std::vector<BoundOrderByNode>& keys) const {
  FunctionalDependencies arguments;
  for (const auto& child : children) {
    arguments.AddValue(*child);
  }
  return absl::c_all_of(keys, [&](const BoundOrderByNode& key) {
    return arguments.IsDependent(*key.expression);
  });
}

bool BoundWindowExpression::IsNodeVolatile() const {
  auto stability =
    aggregate ? aggregate->GetStability() : window->GetStability();
  return stability == FunctionStability::VOLATILE;
}

std::string BoundWindowExpression::ToString() const {
  const auto& function_name =
    aggregate ? aggregate->GetName() : window->GetName();
  return WindowExpression::ToString(*this, function_name.GetIdentifierName());
}

bool BoundWindowExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundWindowExpression>(other_p);
  const auto same_function =
    aggregate ? other.aggregate && *aggregate == *other.aggregate
              : other.window && *window == *other.window;
  return same_function && ignore_nulls == other.ignore_nulls &&
         distinct == other.distinct && start == other.start &&
         end == other.end && exclude_clause == other.exclude_clause &&
         FunctionData::Equals(bind_info.get(), other.bind_info.get()) &&
         Expression::ListEquals(children, other.children) &&
         Expression::ListEquals(partitions, other.partitions) &&
         Expression::Equals(filter_expr, other.filter_expr) &&
         Expression::Equals(start_expr, other.start_expr) &&
         Expression::Equals(end_expr, other.end_expr) &&
         orders == other.orders && arg_orders == other.arg_orders;
}

void BoundWindowExpression::HashNode(absl::Hasher& hasher) const {
  const auto& function =
    aggregate ? static_cast<const BoundSimpleFunction&>(*aggregate) : *window;
  Expression::HashNode(hasher);
  hasher.Add(function, ignore_nulls, distinct, start, end, exclude_clause,
             partitions.size(), filter_expr != nullptr);
  BoundOrderByNode::HashModifiers(hasher, orders);
  BoundOrderByNode::HashModifiers(hasher, arg_orders);
}

bool BoundWindowExpression::PartitionsAreEquivalent(
  const BoundWindowExpression& other) const {
  const auto keys_of = [](const BoundWindowExpression& window) {
    expression_set_t keys;
    for (const auto& partition : window.partitions) {
      keys.emplace(*partition);
    }
    return keys;
  };
  return Expression::ListEquals(partitions, other.partitions) ||
         keys_of(*this) == keys_of(other);
}

idx_t BoundWindowExpression::GetSharedOrders(
  const std::vector<BoundOrderByNode>& lhs,
  const std::vector<BoundOrderByNode>& rhs) {
  const auto overlap = std::min(lhs.size(), rhs.size());
  return absl::c_equal(std::span(lhs).first(overlap),
                       std::span(rhs).first(overlap))
           ? overlap
           : 0;
}

void BoundWindowExpression::RetainSQLRange(optional_ptr<const Expression> start,
                                           optional_ptr<const Expression> end,
                                           const LogicalType& order_type) {
  const auto literal = [](optional_ptr<const Expression> bound) {
    const auto* value =
      bound ? BoundConstantExpression::TryGet(*bound) : nullptr;
    return value ? ConstantExpression::FromValue(*value) : nullptr;
  };
  sql_range_start = literal(start);
  sql_range_end = literal(end);
  sql_range_order_type = order_type;
}

std::unique_ptr<Expression> BoundWindowExpression::Copy() const {
  std::unique_ptr<BoundAggregateFunction> agg_copy;
  if (aggregate) {
    agg_copy = std::make_unique<BoundAggregateFunction>(*aggregate);
  }
  std::unique_ptr<BoundWindowFunction> win_copy;
  if (window) {
    win_copy = std::make_unique<BoundWindowFunction>(*window);
  }
  std::unique_ptr<FunctionData> bind_copy;
  if (bind_info) {
    bind_copy = bind_info->Copy();
  }
  auto new_window = std::make_unique<BoundWindowExpression>(
    return_type, std::move(agg_copy), std::move(win_copy),
    std::move(bind_copy));
  new_window->CopyProperties(*this);
  for (auto& child : children) {
    new_window->children.push_back(child->Copy());
  }
  for (auto& e : partitions) {
    new_window->partitions.push_back(e->Copy());
  }
  for (auto& ps : partitions_stats) {
    if (ps) {
      new_window->partitions_stats.push_back(ps->ToUnique());
    } else {
      new_window->partitions_stats.push_back(nullptr);
    }
  }
  for (auto& o : orders) {
    new_window->orders.emplace_back(o.type, o.null_order, o.expression->Copy());
  }

  for (auto& o : arg_orders) {
    new_window->arg_orders.emplace_back(o.type, o.null_order,
                                        o.expression->Copy());
  }

  new_window->filter_expr = filter_expr ? filter_expr->Copy() : nullptr;

  new_window->start = start;
  new_window->end = end;
  new_window->exclude_clause = exclude_clause;
  new_window->start_expr = start_expr ? start_expr->Copy() : nullptr;
  new_window->end_expr = end_expr ? end_expr->Copy() : nullptr;
  new_window->sql_range_start =
    sql_range_start ? sql_range_start->Copy() : nullptr;
  new_window->sql_range_end = sql_range_end ? sql_range_end->Copy() : nullptr;
  new_window->sql_range_order_type = sql_range_order_type;
  new_window->sql_range_start_boundary =
    sql_range_start_boundary
      ? std::make_unique<WindowRangeBoundary>(*sql_range_start_boundary)
      : nullptr;
  new_window->sql_range_end_boundary =
    sql_range_end_boundary
      ? std::make_unique<WindowRangeBoundary>(*sql_range_end_boundary)
      : nullptr;
  new_window->sql_range_order_casts = sql_range_order_casts;
  new_window->ignore_nulls = ignore_nulls;
  new_window->distinct = distinct;

  for (auto& es : expr_stats) {
    if (es) {
      new_window->expr_stats.push_back(es->ToUnique());
    } else {
      new_window->expr_stats.push_back(nullptr);
    }
  }
  return std::move(new_window);
}

void BoundWindowExpression::Serialize(Serializer& serializer) const {
  Expression::Serialize(serializer);
  serializer.WriteProperty(200, "return_type", return_type);
  serializer.WriteProperty(201, "children", children);
  if (type == ExpressionType::WINDOW_AGGREGATE) {
    D_ASSERT(aggregate);
    WriteFunction(serializer, *aggregate, bind_info.get());
  } else if (type == ExpressionType::WINDOW_FUNCTION) {
    D_ASSERT(window);
    WriteFunction(serializer, *window, bind_info.get());
  }  // else the expression type is all we need as there is no binding info.
  serializer.WriteProperty(202, "partitions", partitions);
  serializer.WriteProperty(203, "orders", orders);
  serializer.WritePropertyWithDefault(204, "filters", filter_expr,
                                      std::unique_ptr<Expression>());
  serializer.WriteProperty(205, "ignore_nulls", ignore_nulls);
  serializer.WriteProperty(206, "start", start);
  serializer.WriteProperty(207, "end", end);
  serializer.WritePropertyWithDefault(208, "start_expr", start_expr,
                                      std::unique_ptr<Expression>());
  serializer.WritePropertyWithDefault(209, "end_expr", end_expr,
                                      std::unique_ptr<Expression>());
  serializer.WriteProperty(212, "exclude_clause", exclude_clause);
  serializer.WriteProperty(213, "distinct", distinct);
  serializer.WriteProperty(214, "arg_orders", arg_orders);
  serializer.WritePropertyWithDefault(215, "sql_range_start", sql_range_start,
                                      std::unique_ptr<ParsedExpression>());
  serializer.WritePropertyWithDefault(216, "sql_range_end", sql_range_end,
                                      std::unique_ptr<ParsedExpression>());
  serializer.WritePropertyWithDefault<LogicalType>(
    217, "sql_range_order_type", sql_range_order_type, LogicalType::INVALID);
  serializer.WritePropertyWithDefault(218, "sql_range_start_boundary",
                                      sql_range_start_boundary,
                                      std::unique_ptr<WindowRangeBoundary>());
  serializer.WritePropertyWithDefault(219, "sql_range_end_boundary",
                                      sql_range_end_boundary,
                                      std::unique_ptr<WindowRangeBoundary>());
  serializer.WritePropertyWithDefault<std::vector<WindowRangeCast>>(
    220, "sql_range_order_casts", sql_range_order_casts);
}

}  // namespace duckdb
