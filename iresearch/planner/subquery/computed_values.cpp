////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/planner/subquery/computed_values.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include <optional>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression_nullability.hpp"
#include "iresearch/planner/operator/logical_cte.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_dependent_join.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

bool CombinesConditions(const Expression& expr) {
  switch (expr.GetExpressionType()) {
    case ExpressionType::COMPARE_BETWEEN:
    case ExpressionType::COMPARE_IN:
    case ExpressionType::CONJUNCTION_AND:
    case ExpressionType::CONJUNCTION_OR:
    case ExpressionType::OPERATOR_IS_NULL:
    case ExpressionType::OPERATOR_IS_NOT_NULL:
    case ExpressionType::OPERATOR_NOT:
      return true;
    default:
      return BoundComparisonExpression::IsComparison(expr);
  }
}

irs::containers::FlatHashSet<TableIndex> GetTables(const Expression& expr) {
  irs::containers::FlatHashSet<TableIndex> tables;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& column) {
      if (column.Depth() == 0) {
        tables.insert(column.Binding().table_index);
      }
    });
  return tables;
}

std::unique_ptr<Expression> NumberColumns(const Expression& expr) {
  auto result = expr.Copy();
  column_binding_map_t<ProjectionIndex> numbers;
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    result, [&](BoundColumnRefExpression& column, auto&) {
      const auto number =
        numbers.try_emplace(column.Binding(), numbers.size()).first->second;
      column.BindingMutable() = ColumnBinding(TableIndex(0), number);
      column.DepthMutable() = 0;
    });
  return result;
}

bool HaveSameShape(const Expression& left, const Expression& right) {
  return left.GetExpressionType() == right.GetExpressionType() &&
         left.GetReturnType() == right.GetReturnType() &&
         Expression::Equals(*NumberColumns(left), *NumberColumns(right));
}

void ReplaceWithColumns(
  std::unique_ptr<Expression>& expr,
  absl::FunctionRef<std::optional<ColumnBinding>(const Expression&)>
    find_column) {
  if (const auto column = find_column(*expr)) {
    expr = std::make_unique<BoundColumnRefExpression>(expr->GetReturnType(),
                                                      *column);
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      ReplaceWithColumns(child, find_column);
    });
}

}  // namespace

ComputedValues::ComputedValues(optional_ptr<ExpressionRewriter> rewriter)
  : rewriter(rewriter) {}

void ComputedValues::Add(const Expression& value, LogicalOperator& subquery) {
  if (value.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    return;
  }
  for (auto& binding : subquery.GetColumnBindings()) {
    columns.insert(binding);
  }
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.push_back(value.Copy());
  if (rewriter) {
    LogicalProjection projection(TableIndex(0), std::move(expressions));
    rewriter->VisitOperator(projection);
    expressions = std::move(projection.expressions);
  }
  values.push_back(std::move(expressions[0]));
}

void ComputedValues::FollowColumns(const LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& projection = downCast<LogicalProjection>(op);
    for (auto index : ProjectionIndex::GetIndexes(op.expressions.size())) {
      auto& expr = *op.expressions[index];
      if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
          columns.contains(
            downCast<BoundColumnRefExpression>(expr).Binding())) {
        columns.insert(ColumnBinding(projection.table_index, index));
      }
    }
  } else if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    auto& ref = downCast<LogicalCTERef>(op);
    if (const auto entry = cte_columns.find(ref.cte_index);
        entry != cte_columns.end()) {
      for (auto index : entry->second) {
        columns.insert(ColumnBinding(ref.table_index, index));
      }
    }
  }
}

void ComputedValues::Collect(const LogicalOperator& op) {
  StackDepth::Check();
  for (auto& child : op.children) {
    Collect(*child);
    if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
        &child == &op.children[0]) {
      auto& definition = cte_columns[downCast<LogicalCTE>(op).table_index];
      const auto outputs = child->GetColumnBindings();
      for (auto index : ProjectionIndex::GetIndexes(outputs.size())) {
        if (columns.contains(outputs[index])) {
          definition.push_back(index);
        }
      }
    }
  }
  if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    if (auto& value = downCast<LogicalDependentJoin>(op).value) {
      Add(*value, *op.children[1]);
    }
  } else if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    if (auto& value = downCast<LogicalComparisonJoin>(op).value_above) {
      Add(*value, *op.children[1]);
    }
  }
  if (!columns.empty()) {
    FollowColumns(op);
  }
}

bool ComputedValues::Contains(const Expression& expr) const {
  return absl::c_any_of(values, [&](const std::unique_ptr<Expression>& value) {
    return HaveSameShape(*value, expr);
  });
}

bool ComputedValues::AppearIn(const Expression& expr) const {
  return Contains(expr) ||
         ExpressionIterator::AnyChild(
           expr, [&](const Expression& child) { return AppearIn(child); });
}

std::unique_ptr<Expression> ComputedValues::ReplaceIn(
  const Expression& condition) const {
  auto result = condition.Copy();
  if (values.empty()) {
    return result;
  }
  ReplaceWithColumns(
    result, [&](const Expression& expr) -> std::optional<ColumnBinding> {
      std::optional<ColumnBinding> read;
      ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
        expr, [&](const BoundColumnRefExpression& column) {
          if (!read && columns.contains(column.Binding())) {
            read = column.Binding();
          }
        });
      if (CombinesConditions(expr) || (!Contains(expr) && AppearIn(expr))) {
        return std::nullopt;
      }
      return read;
    });
  return result;
}

static bool RejectsNull(const Expression& condition,
                        const std::vector<ColumnBinding>& columns) {
  const auto becomes_null = [&](const Expression& expr) {
    return ExpressionBecomesNull(
      expr, [&](const BoundColumnRefExpression& column) {
        return absl::c_linear_search(columns, column.Binding());
      });
  };
  const auto rejects_null = [&](const Expression& expr) {
    return RejectsNull(expr, columns);
  };
  switch (condition.GetExpressionType()) {
    case ExpressionType::CONJUNCTION_AND:
      return ExpressionIterator::AnyChild(condition, rejects_null);
    case ExpressionType::CONJUNCTION_OR:
      return ExpressionIterator::AllChild(condition, rejects_null);
    case ExpressionType::OPERATOR_IS_NOT_NULL:
      return ExpressionIterator::AnyChild(condition, becomes_null);
    case ExpressionType::COMPARE_IN:
      return becomes_null(
        *downCast<BoundOperatorExpression>(condition).GetChildren()[0]);
    default:
      break;
  }
  return BoundComparisonExpression::IsComparison(condition) &&
             !ComparisonAcceptsNulls(condition.GetExpressionType())
           ? ExpressionIterator::AnyChild(condition, becomes_null)
           : becomes_null(condition);
}

static bool ReadsOnly(const Expression& expr, LogicalOperator& op) {
  const auto columns = op.GetColumnBindings();
  bool result = true;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& column) {
      result = result && absl::c_linear_search(columns, column.Binding());
    });
  return result;
}

bool ComputedValues::OnlyValuesThrow(const Expression& expr) const {
  return expr.CanThrow() && !ReplaceIn(expr)->CanThrow();
}

bool ComputedValues::CombinedWithTables(const Expression& condition,
                                        const LogicalOperator& input) const {
  auto expr = condition.Copy();
  std::reference_wrapper<const LogicalOperator> child = input;
  while (true) {
    auto& op = child.get();
    if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
      child = *op.children[1];
    } else if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
      auto& projection = downCast<LogicalProjection>(op);
      auto below = expr->Copy();
      ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
        below, [&](BoundColumnRefExpression& column,
                   std::unique_ptr<Expression>& slot) {
          if (column.Binding().table_index == projection.table_index) {
            slot =
              projection.expressions[column.Binding().column_index]->Copy();
          }
        });
      if (!OnlyValuesThrow(*below)) {
        break;
      }
      expr = std::move(below);
      child = *op.children[0];
    } else if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
               ReadsOnly(*expr, *op.children[0]) && OnlyValuesThrow(*expr)) {
      child = *op.children[0];
    } else {
      break;
    }
  }
  const auto seen = ReplaceIn(*expr);
  if (child.get().type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
      expr->CanThrow() && !seen->CanThrow()) {
    auto& join = downCast<LogicalComparisonJoin>(child.get());
    if (join.join_type == JoinType::INNER ||
        (join.join_type == JoinType::LEFT &&
         RejectsNull(*seen, join.children[1]->GetColumnBindings()))) {
      return false;
    }
  }
  return GetTables(*seen).size() > 1;
}

}  // namespace duckdb
