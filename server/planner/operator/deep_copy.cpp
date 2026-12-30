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

#include "server/planner/operator/deep_copy.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/column_data_get.hpp"
#include "server/planner/operator/cte.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/dummy_scan.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/expression_get.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/pivot.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/recursive_cte.hpp"
#include "server/planner/operator/repeatability.hpp"
#include "server/planner/operator/secure_view.hpp"
#include "server/planner/operator/set_operation.hpp"
#include "server/planner/operator/unnest.hpp"
#include "server/planner/operator/window.hpp"
#include "server/planner/unique_keys.hpp"

namespace duckdb {

LogicalOperatorDeepCopy::LogicalOperatorDeepCopy(Binder& binder)
  : binder(binder) {}

namespace {

enum class RowsOfCopy : uint8_t {
  None,
  Same,
  MayDiffer,
};

bool EqualValuesCanDiffer(const LogicalType& type) {
  return !type.IsFloating() && TypeVisitor::EqualValuesCanDiffer(type);
}

bool IgnoresOrder(const BoundAggregateFunction& function,
                  const std::vector<std::unique_ptr<Expression>>& arguments) {
  static constexpr std::array<std::string_view, 5> COUNTS = {
    "count", "count_star", "count_if", "approx_count_distinct", "regr_count"};
  static constexpr std::array<std::string_view, 3> SUMS = {"avg", "sum",
                                                           "sum_no_overflow"};
  static constexpr std::array<std::string_view, 6> SELECTED_VALUES = {
    "min", "max", "median", "quantile_disc", "quantile_cont", "mad"};
  static constexpr std::array<std::string_view, 8> OTHERS = {
    "bool_and", "bool_or",   "bit_and",         "bit_or",
    "bit_xor",  "histogram", "histogram_exact", "bitstring_agg"};
  const auto name = function.GetPrimaryName();
  const auto any_argument = [&](auto&& predicate) {
    return absl::c_any_of(arguments,
                          [&](const std::unique_ptr<Expression>& argument) {
                            return predicate(argument->GetReturnType());
                          });
  };
  if (absl::c_linear_search(COUNTS, name)) {
    return true;
  }
  if (absl::c_linear_search(SUMS, name)) {
    return !any_argument(
      [](const LogicalType& type) { return type.IsFloating(); });
  }
  if (absl::c_linear_search(SELECTED_VALUES, name)) {
    return !any_argument(EqualValuesCanDiffer);
  }
  return absl::c_linear_search(OTHERS, name) &&
         !any_argument(TypeVisitor::EqualValuesCanDiffer);
}

using expressions_t = std::vector<std::reference_wrapper<const Expression>>;

void AddColumns(const Expression& key, std::vector<ColumnBinding>& columns) {
  if (key.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    columns.push_back(downCast<BoundColumnRefExpression>(key).Binding());
    return;
  }
  if (key.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return;
  }
  auto& function = downCast<BoundFunctionExpression>(key);
  const auto& name = function.Function().GetName();
  if (name == CreateSortKeyFun::Name || name == RowFun::Name) {
    for (auto& child : function.GetChildren()) {
      AddColumns(*child, columns);
    }
  }
}

std::vector<ColumnBinding> GetColumns(const expressions_t& keys) {
  std::vector<ColumnBinding> columns;
  for (const Expression& key : keys) {
    AddColumns(key, columns);
  }
  return columns;
}

bool HasUniqueOrder(LogicalOperator& input, expressions_t keys,
                    const std::vector<BoundOrderByNode>& orders) {
  for (auto& order : orders) {
    keys.emplace_back(*order.expression);
  }
  return KeysAreUnique(input, GetColumns(keys), true);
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
             (!EqualValuesCanDiffer(argument->GetReturnType()) &&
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
  static constexpr std::array<std::string_view, 2> ROW_OF_KEY = {"arg_min",
                                                                 "arg_max"};
  static constexpr std::array<std::string_view, 3> ANY_ROW = {"first", "last",
                                                              "any_value"};
  const auto name = aggregate.Function().GetPrimaryName();
  auto keys =
    op.grouping_sets.size() > 1 ? expressions_t() : ToExpressions(op.groups);
  const auto& arguments = aggregate.GetChildren();
  bool returns_first = absl::c_linear_search(ANY_ROW, name);
  if (aggregate.GetOrderBys()) {
    if (IsOrderedByArguments(aggregate)) {
      return true;
    }
    for (auto& order : aggregate.GetOrderBys()->orders) {
      keys.emplace_back(*order.expression);
    }
  } else if (absl::c_any_of(ROW_OF_KEY, [&](const std::string_view prefix) {
               return name.starts_with(prefix);
             })) {
    keys.emplace_back(*arguments[1]);
    returns_first = true;
  } else if (aggregate.GetReturnType().IsFloating() && !returns_first) {
    return false;
  }
  const auto columns = GetColumns(keys);
  auto& input = *op.children[0];
  if (returns_first) {
    return KeysDetermine(input, columns, *arguments[0]);
  }
  return absl::c_all_of(arguments,
                        [&](const std::unique_ptr<Expression>& argument) {
                          return KeysDetermine(input, columns, *argument);
                        });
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
      TypeVisitor::EqualValuesCanDiffer(window.GetReturnType()) &&
      !IgnoresOrder(*window.AggregateFunction(), window.GetChildren())) {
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

void CollectLists(const Expression& expr, column_binding_set_t& sorted,
                  column_binding_set_t& others) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    others.insert(downCast<BoundColumnRefExpression>(expr).Binding());
    return;
  }
  bool sorts_argument =
    expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
    downCast<BoundFunctionExpression>(expr).Function().GetPrimaryName() ==
      "list_sort";
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    if (sorts_argument &&
        child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
      sorted.insert(downCast<BoundColumnRefExpression>(child).Binding());
    } else {
      CollectLists(child, sorted, others);
    }
    sorts_argument = false;
  });
}

column_binding_set_t FindSortedLists(const LogicalOperator& op) {
  column_binding_set_t sorted;
  if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
    column_binding_set_t others;
    for (auto& expression : op.expressions) {
      CollectLists(*expression, sorted, others);
    }
    absl::erase_if(sorted, [&](const ColumnBinding column) {
      return others.contains(column);
    });
  }
  return sorted;
}

bool IsSortedList(const LogicalAggregate& op, idx_t index,
                  const column_binding_set_t& sorted) {
  auto& aggregate = downCast<BoundAggregateExpression>(*op.expressions[index]);
  return aggregate.Function().GetPrimaryName() == "list" &&
         sorted.contains({op.aggregate_index, ProjectionIndex(index)}) &&
         !EqualValuesCanDiffer(aggregate.GetChildren()[0]->GetReturnType());
}

RowsOfCopy ClassifyCopy(LogicalOperator& op,
                        const column_binding_set_t& sorted_lists = {}) {
  StackDepth::Check();
  if (auto input = FindSubqueryInput(op)) {
    return ClassifyCopy(*input) == RowsOfCopy::MayDiffer ? RowsOfCopy::MayDiffer
                                                         : RowsOfCopy::Same;
  }
  bool no_input = !op.children.empty();
  const auto sorted_below = FindSortedLists(op);
  for (auto& child : op.children) {
    const auto rows = ClassifyCopy(*child, sorted_below);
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
      for (idx_t i = 0; i < aggregate.expressions.size(); i++) {
        if (!IsSortedList(aggregate, i, sorted_lists) &&
            !DependsOnlyOnRows(
              downCast<BoundAggregateExpression>(*aggregate.expressions[i]),
              aggregate)) {
          return RowsOfCopy::MayDiffer;
        }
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

void LogicalOperatorDeepCopy::Renumber(TableIndex& field) {
  auto new_idx = binder.GenerateTableIndex();
  table_idx_replacements[field] = new_idx;
  field = new_idx;
}

// Single-field version
template<typename T>
void LogicalOperatorDeepCopy::ReplaceTableIndex(LogicalOperator& op) {
  Renumber(TableIndexAccessor<T>::Get(downCast<T>(op)));
}

// Multi-field version
template<typename T>
void LogicalOperatorDeepCopy::ReplaceTableIndexMulti(LogicalOperator& op) {
  for (auto& field : TableIndexAccessor<T>::Get(downCast<T>(op))) {
    Renumber(field.get());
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
  irs::containers::FlatHashMap<TableIndex, TableIndex>& table_idx_replacements)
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
