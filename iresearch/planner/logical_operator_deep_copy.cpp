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

#include "iresearch/planner/logical_operator_deep_copy.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/planner/expression/list.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/logical_operator_repeatability.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/planner/unique_keys.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalOperatorDeepCopy::LogicalOperatorDeepCopy(Binder& binder)
  : binder(binder) {}

namespace {

enum class RowsOfCopy : uint8_t {
  None,
  Same,
  MayDiffer,
};

bool IgnoresOrder(const BoundAggregateFunction& function,
                  const std::vector<std::unique_ptr<Expression>>& arguments) {
  static constexpr std::array<std::string_view, 4> COUNTS = {
    "count", "count_star", "count_if", "approx_count_distinct"};
  static constexpr std::array<std::string_view, 13> EXACT = {
    "avg",      "min",           "max",          "sum",    "sum_no_overflow",
    "bool_and", "bool_or",       "bit_and",      "bit_or", "bit_xor",
    "median",   "quantile_disc", "quantile_cont"};
  const auto& name = function.GetName().GetIdentifierName();
  return absl::c_linear_search(COUNTS, name) ||
         (absl::c_linear_search(EXACT, name) &&
          absl::c_all_of(arguments,
                         [](const std::unique_ptr<Expression>& argument) {
                           return !TypeVisitor::EqualValuesCanDiffer(
                             argument->GetReturnType());
                         }));
}

using expressions_t = std::vector<std::reference_wrapper<const Expression>>;

bool HasUniqueKey(LogicalOperator& input, const expressions_t& keys) {
  std::vector<ColumnBinding> columns;
  for (const Expression& key : keys) {
    if (key.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
      columns.push_back(downCast<BoundColumnRefExpression>(key).Binding());
    }
  }
  return KeysAreUnique(input, std::move(columns));
}

bool HasUniqueOrder(LogicalOperator& input, expressions_t keys,
                    const std::vector<BoundOrderByNode>& orders) {
  for (auto& order : orders) {
    keys.emplace_back(*order.expression);
  }
  return HasUniqueKey(input, keys);
}

expressions_t ToExpressions(
  const std::vector<std::unique_ptr<Expression>>& expressions) {
  expressions_t result;
  for (auto& expression : expressions) {
    result.emplace_back(*expression);
  }
  return result;
}

bool IsOrderedByArguments(const BoundAggregateExpression& aggregate) {
  return absl::c_all_of(
    aggregate.GetChildren(), [&](const std::unique_ptr<Expression>& argument) {
      return argument->IsFoldable() ||
             (!TypeVisitor::EqualValuesCanDiffer(argument->GetReturnType()) &&
              absl::c_any_of(aggregate.GetOrderBys()->orders,
                             [&](const BoundOrderByNode& order) {
                               return Expression::Equals(*order.expression,
                                                         *argument);
                             }));
    });
}

bool DependsOnlyOnRows(const BoundAggregateExpression& aggregate,
                       const LogicalAggregate& op) {
  if (IgnoresOrder(aggregate.Function(), aggregate.GetChildren())) {
    return true;
  }
  auto keys =
    op.grouping_sets.size() > 1 ? expressions_t() : ToExpressions(op.groups);
  if (aggregate.GetOrderBys()) {
    return IsOrderedByArguments(aggregate) ||
           HasUniqueOrder(*op.children[0], std::move(keys),
                          aggregate.GetOrderBys()->orders);
  }
  static constexpr std::array<std::string_view, 4> ROW_OF_KEY = {
    "arg_min", "arg_max", "min_by", "max_by"};
  const std::string_view name =
    aggregate.Function().GetName().GetIdentifierName();
  if (absl::c_none_of(ROW_OF_KEY, [&](const std::string_view prefix) {
        return name.starts_with(prefix);
      })) {
    return false;
  }
  keys.emplace_back(*aggregate.GetChildren()[1]);
  return HasUniqueKey(*op.children[0], keys);
}

bool IsBoundedByRows(const WindowBoundary boundary) {
  return boundary == WindowBoundary::CURRENT_ROW_ROWS ||
         boundary == WindowBoundary::EXPR_PRECEDING_ROWS ||
         boundary == WindowBoundary::EXPR_FOLLOWING_ROWS;
}

bool DependsOnlyOnRows(const BoundWindowExpression& window,
                       LogicalOperator& input) {
  const auto type = window.GetExpressionType();
  if (!IsBoundedByRows(window.WindowStart()) &&
      !IsBoundedByRows(window.WindowEnd()) &&
      (type == ExpressionType::WINDOW_RANK ||
       type == ExpressionType::WINDOW_RANK_DENSE ||
       type == ExpressionType::WINDOW_PERCENT_RANK ||
       type == ExpressionType::WINDOW_CUME_DIST ||
       (type == ExpressionType::WINDOW_AGGREGATE &&
        IgnoresOrder(*window.AggregateFunction(), window.GetChildren())))) {
    return true;
  }
  if (type == ExpressionType::WINDOW_AGGREGATE &&
      TypeVisitor::EqualValuesCanDiffer(window.GetReturnType())) {
    return false;
  }
  const auto partitions = ToExpressions(window.Partitions());
  return HasUniqueOrder(input, partitions, window.OrderBy()) &&
         (window.ArgOrders().empty() ||
          HasUniqueOrder(input, partitions, window.ArgOrders()));
}

bool TakesTheSameRows(const LogicalLimit& limit) {
  std::reference_wrapper<LogicalOperator> input = *limit.children[0];
  while (input.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
    input = *input.get().children[0];
  }
  return input.get().type == LogicalOperatorType::LOGICAL_ORDER_BY &&
         limit.limit_val.Type() < LimitNodeType::EXPRESSION_VALUE &&
         limit.offset_val.Type() < LimitNodeType::EXPRESSION_VALUE &&
         HasUniqueOrder(*input.get().children[0], {},
                        downCast<LogicalOrder>(input.get()).orders);
}

bool IsPlainAggregate(const Expression& expression, const Identifier& name) {
  auto& aggregate = downCast<BoundAggregateExpression>(expression);
  return aggregate.Function().GetName() == name && !aggregate.GetFilter() &&
         !aggregate.IsDistinct();
}

bool RaisesError(const Expression& expression) {
  return (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
          ErrorFun::IsError(
            downCast<BoundFunctionExpression>(expression).Function())) ||
         ExpressionIterator::AnyChild(expression, RaisesError);
}

optional_ptr<LogicalOperator> FindSubqueryInput(LogicalOperator& op) {
  const bool checks_one_row =
    op.type == LogicalOperatorType::LOGICAL_PROJECTION &&
    op.expressions.size() == 1 &&
    op.expressions[0]->GetExpressionClass() == ExpressionClass::BOUND_CASE &&
    RaisesError(*op.expressions[0]);
  auto& values = checks_one_row ? *op.children[0] : op;
  if (values.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
      !downCast<LogicalAggregate>(values).groups.empty() ||
      downCast<LogicalAggregate>(values).grouping_sets.size() > 1) {
    return nullptr;
  }
  auto& input = *values.children[0];
  if (checks_one_row) {
    return values.expressions.size() == 2 &&
               IsPlainAggregate(*values.expressions[0], FirstFun::Name) &&
               IsPlainAggregate(*values.expressions[1], CountStarFun::Name)
             ? &input
             : nullptr;
  }
  if (values.expressions.size() != 1 ||
      !IsPlainAggregate(*values.expressions[0], CountStarFun::Name) ||
      input.type != LogicalOperatorType::LOGICAL_LIMIT) {
    return nullptr;
  }
  auto& limit = downCast<LogicalLimit>(input);
  return limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE &&
             limit.offset_val.Type() == LimitNodeType::UNSET
           ? input.children[0].get()
           : nullptr;
}

RowsOfCopy ClassifyCopy(LogicalOperator& op) {
  StackDepth::Check();
  if (auto input = FindSubqueryInput(op)) {
    return ClassifyCopy(*input) == RowsOfCopy::MayDiffer ? RowsOfCopy::MayDiffer
                                                         : RowsOfCopy::Same;
  }
  bool no_input = !op.children.empty();
  for (auto& child : op.children) {
    const auto rows = ClassifyCopy(*child);
    if (rows == RowsOfCopy::MayDiffer) {
      return rows;
    }
    no_input = no_input && rows == RowsOfCopy::None;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
      return RowsOfCopy::None;
    case LogicalOperatorType::LOGICAL_LIMIT:
      if (!no_input && TakesTheSameRows(downCast<LogicalLimit>(op))) {
        return RowsOfCopy::Same;
      }
      [[fallthrough]];
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_TOP_N:
      if (no_input) {
        return RowsOfCopy::None;
      }
      break;
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      auto& aggregate = downCast<LogicalAggregate>(op);
      if (no_input) {
        return aggregate.groups.empty() ||
                   absl::c_any_of(aggregate.grouping_sets, &GroupingSet::empty)
                 ? RowsOfCopy::Same
                 : RowsOfCopy::None;
      }
      if (!absl::c_all_of(aggregate.expressions,
                          [&](const std::unique_ptr<Expression>& expression) {
                            return DependsOnlyOnRows(
                              downCast<BoundAggregateExpression>(*expression),
                              aggregate);
                          })) {
        return RowsOfCopy::MayDiffer;
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_WINDOW:
      if (no_input) {
        return RowsOfCopy::None;
      }
      if (!absl::c_all_of(
            op.expressions, [&](const std::unique_ptr<Expression>& expression) {
              return DependsOnlyOnRows(
                downCast<BoundWindowExpression>(*expression), *op.children[0]);
            })) {
        return RowsOfCopy::MayDiffer;
      }
      break;
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
      return downCast<LogicalRecursiveCTE>(op).key_targets.empty()
               ? RowsOfCopy::Same
               : RowsOfCopy::MayDiffer;
    case LogicalOperatorType::LOGICAL_GET: {
      auto& get = downCast<LogicalGet>(op);
      if (!get.function.serialize && !get.extra_info.file_filters.empty()) {
        return RowsOfCopy::MayDiffer;
      }
      break;
    }
    default:
      break;
  }
  return ClassifyLogicalOperatorRepeatability(op) ==
             LogicalOperatorRepeatability::REPEATABLE
           ? RowsOfCopy::Same
           : RowsOfCopy::MayDiffer;
}

}  // namespace

std::unique_ptr<LogicalOperator> LogicalOperatorDeepCopy::TryDeepCopy(
  LogicalOperator& op, PlanCopyRows rows) {
  if (rows == PlanCopyRows::MUST_MATCH &&
      ClassifyCopy(op) == RowsOfCopy::MayDiffer) {
    return nullptr;
  }
  auto copy = op.Copy();
  if (!copy) {
    return nullptr;
  }
  VisitOperator(*copy);
  TableBindingReplacer replacer(table_idx_replacements);
  replacer.VisitOperator(*copy);
  return copy;
}

// The following templates of TableIndexAccessor with ReplaceTableIndex and
// ReplaceTableIndexMulti reduces the amount of code significantly.
template<typename T>
struct TableIndexAccessor {
  static TableIndex& Get(T& plan) {
    return plan.table_index;  // default
  }
};

template<>
struct TableIndexAccessor<LogicalAggregate> {
  static std::vector<std::reference_wrapper<TableIndex>> Get(
    LogicalAggregate& plan) {
    return {std::ref(plan.group_index), std::ref(plan.aggregate_index),
            std::ref(plan.groupings_index)};
  }
};

template<>
struct TableIndexAccessor<LogicalWindow> {
  static TableIndex& Get(LogicalWindow& plan) { return plan.window_index; }
};

template<>
struct TableIndexAccessor<LogicalUnnest> {
  static TableIndex& Get(LogicalUnnest& plan) { return plan.unnest_index; }
};

template<>
struct TableIndexAccessor<LogicalPivot> {
  static TableIndex& Get(LogicalPivot& plan) { return plan.pivot_index; }
};

template<>
struct TableIndexAccessor<LogicalJoin> {
  static TableIndex& Get(LogicalJoin& plan) { return plan.mark_index; }
};

// Single-field version
template<typename T>
void LogicalOperatorDeepCopy::ReplaceTableIndex(LogicalOperator& op) {
  auto& plan = downCast<T>(op);
  auto& field = TableIndexAccessor<T>::Get(plan);
  auto new_idx = binder.GenerateTableIndex();
  table_idx_replacements[field] = new_idx;
  field = new_idx;
}

// Multi-field version
template<typename T>
void LogicalOperatorDeepCopy::ReplaceTableIndexMulti(LogicalOperator& op) {
  auto& plan = downCast<T>(op);
  for (auto& field_ref : TableIndexAccessor<T>::Get(plan)) {
    auto& field = field_ref.get();
    auto new_idx = binder.GenerateTableIndex();
    table_idx_replacements[field] = new_idx;
    field = new_idx;
  }
}

void LogicalOperatorDeepCopy::VisitOperator(LogicalOperator& op) {
  // Because we are changing table bindings, VisitOperatorChildren will clear
  // projection maps Therefore, the recursion is implemented here to avoid that
  for (auto& child : op.children) {
    VisitOperator(*child);
  }

  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
      ReplaceTableIndex<LogicalProjection>(op);
      break;

    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      ReplaceTableIndexMulti<LogicalAggregate>(op);
      break;

    case LogicalOperatorType::LOGICAL_WINDOW:
      ReplaceTableIndex<LogicalWindow>(op);
      break;
    case LogicalOperatorType::LOGICAL_UNNEST: {
      ReplaceTableIndex<LogicalUnnest>(op);
      break;
    }
    case LogicalOperatorType::LOGICAL_PIVOT: {
      ReplaceTableIndex<LogicalPivot>(op);
      break;
    }

    // -----------------------------
    // Data sources
    // -----------------------------
    case LogicalOperatorType::LOGICAL_GET: {
      ReplaceTableIndex<LogicalGet>(op);
      break;
    }
    case LogicalOperatorType::LOGICAL_CHUNK_GET: {
      ReplaceTableIndex<LogicalColumnDataGet>(op);
      break;
    }
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET: {
      ReplaceTableIndex<LogicalExpressionGet>(op);
      break;
    }
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN: {
      ReplaceTableIndex<LogicalDummyScan>(op);
      break;
    }
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT: {
      auto& empty_result = downCast<LogicalEmptyResult>(op);
      for (auto& binding : empty_result.bindings) {
        if (table_idx_replacements.find(binding.table_index) ==
            table_idx_replacements.end()) {
          table_idx_replacements[binding.table_index] =
            binder.GenerateTableIndex();
        }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_CTE_REF: {
      ReplaceTableIndex<LogicalCTERef>(op);
      break;
    }
    // -----------------------------
    // Joins
    // -----------------------------
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
    case LogicalOperatorType::LOGICAL_JOIN: {
      auto& join = downCast<LogicalJoin>(op);
      // Only replace the mark index for JOINs that have a valid mark index in
      // the first place
      if (join.join_type == JoinType::MARK) {
        ReplaceTableIndex<LogicalJoin>(op);
      }
      break;
    }
    // -----------------------------
    // SetOps
    // -----------------------------
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT: {
      ReplaceTableIndex<LogicalSetOperation>(op);
      break;
    }
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
      ReplaceTableIndex<LogicalCTE>(op);
      break;
    }

    default:
      break;
  }
}

TableBindingReplacer::TableBindingReplacer(
  irs::containers::NodeHashMap<TableIndex, TableIndex>& table_idx_replacements)
  : table_idx_replacements(table_idx_replacements) {}

void TableBindingReplacer::VisitOperator(LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
      // The visitor does not catch the correlated_column vector,
      // therefore we need to special case it.
      auto& cte = downCast<LogicalCTE>(op);
      for (auto& col : cte.correlated_columns) {
        auto entry = table_idx_replacements.find(col.binding.table_index);
        if (entry != table_idx_replacements.end()) {
          col.binding.table_index = entry->second;
        }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_CTE_REF: {
      // Similarly, the visitor is unable to replace the cte reference's
      // cte_index, which may have changed. We have to check that and adapt
      // accordingly.
      auto& cteref = downCast<LogicalCTERef>(op);
      auto entry = table_idx_replacements.find(cteref.cte_index);
      if (entry != table_idx_replacements.end()) {
        cteref.cte_index = entry->second;
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_SECURE_VIEW: {
      auto& view = downCast<LogicalSecureView>(op);
      for (auto& binding : view.output_bindings) {
        auto entry = table_idx_replacements.find(binding.table_index);
        if (entry != table_idx_replacements.end()) {
          binding.table_index = entry->second;
        }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT: {
      auto& empty_result = downCast<LogicalEmptyResult>(op);
      for (auto& binding : empty_result.bindings) {
        auto entry = table_idx_replacements.find(binding.table_index);
        if (entry != table_idx_replacements.end()) {
          binding.table_index = entry->second;
        }
      }
      break;
    }
    default:
      break;
  }

  // Because we are changing table bindings, VisitOperatorChildren will clear
  // projection maps Therefore, the recursion is implemented here to avoid that
  for (auto& child : op.children) {
    VisitOperator(*child);
  }
  VisitOperatorExpressions(op);
}

void TableBindingReplacer::VisitExpression(
  std::unique_ptr<Expression>* expression) {
  auto& expr = *expression;
  if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& bound_column_ref = downCast<BoundColumnRefExpression>(*expr);
    auto entry =
      table_idx_replacements.find(bound_column_ref.Binding().table_index);
    if (entry != table_idx_replacements.end()) {
      bound_column_ref.BindingMutable().table_index = entry->second;
    }
  }

  VisitExpressionChildren(**expression);
}

}  // namespace duckdb
