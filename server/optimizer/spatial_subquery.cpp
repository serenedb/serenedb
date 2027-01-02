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

#include "server/optimizer/spatial_subquery.hpp"

#include <absl/algorithm/container.h>

#include <iterator>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/spatial_join.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/dependent_join.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/visitor.hpp"

namespace sdb::optimizer {
namespace {

using duckdb::BoundColumnRefExpression;
using duckdb::Expression;
using duckdb::ExpressionIterator;
using duckdb::ExpressionType;
using duckdb::JoinType;
using duckdb::LogicalDependentJoin;
using duckdb::LogicalFilter;
using duckdb::LogicalOperator;
using duckdb::LogicalOperatorType;
using irs::utils::downCast;

using Plan = std::unique_ptr<LogicalOperator>;
using Conditions = std::vector<std::unique_ptr<Expression>>;

bool ReadsOuterRow(const Expression& expression) {
  return ExpressionIterator::AnyExpression<BoundColumnRefExpression>(
    expression, [](const auto& ref) { return ref.Depth() != 0; });
}

bool ReadsOuterRow(const LogicalOperator& op) {
  bool reads = false;
  duckdb::LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expression) {
      reads = reads || ReadsOuterRow(**expression);
    });
  return reads || absl::c_any_of(op.children, [](const Plan& child) {
           return ReadsOuterRow(*child);
         });
}

bool ReadsTable(const Expression& expression, duckdb::TableIndex table) {
  return ExpressionIterator::AnyExpression<BoundColumnRefExpression>(
    expression,
    [&](const auto& ref) { return ref.Binding().table_index == table; });
}

bool KeepsWhetherRowsExist(const LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      return true;
    case LogicalOperatorType::LOGICAL_LIMIT: {
      const auto& limit = downCast<duckdb::LogicalLimit>(op);
      return limit.offset_val.Type() == duckdb::LimitNodeType::UNSET &&
             limit.limit_val.Type() == duckdb::LimitNodeType::CONSTANT_VALUE &&
             limit.limit_val.GetConstantValue() != 0;
    }
    default:
      return false;
  }
}

std::unique_ptr<Expression> OnBothRows(const Expression& condition,
                                       LogicalOperator& outer) {
  auto result = condition.Copy();
  const auto columns = outer.GetColumnBindings();
  bool found = true;
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    result, [&](auto& ref, auto&) {
      if (ref.Depth() != 0) {
        found = found && ref.Depth() == 1 &&
                absl::c_linear_search(columns, ref.Binding());
        ref.DepthMutable() = 0;
      }
    });
  return found ? std::move(result) : nullptr;
}

Plan JoinRowsThatExist(duckdb::ClientContext& context,
                       LogicalDependentJoin& join, JoinType type) {
  if (!join.left_projection_map.empty() || !join.right_projection_map.empty() ||
      join.children[1]->HasVolatileExpressions()) {
    return nullptr;
  }
  auto* rows = &join.children[1];
  while (KeepsWhetherRowsExist(**rows)) {
    rows = &(*rows)->children[0];
  }
  if ((*rows)->type != LogicalOperatorType::LOGICAL_FILTER) {
    return nullptr;
  }
  auto& filter = downCast<LogicalFilter>(**rows);
  if (!filter.projection_map.empty() || ReadsOuterRow(*filter.children[0])) {
    return nullptr;
  }
  LogicalFilter::SplitPredicates(filter.expressions);
  auto& outer = *join.children[0];
  Conditions on_both;
  for (const auto& condition : filter.expressions) {
    if (ReadsOuterRow(*condition)) {
      on_both.push_back(OnBothRows(*condition, outer));
      if (!on_both.back()) {
        return nullptr;
      }
    }
  }
  if (absl::c_none_of(on_both, [&](const auto& condition) {
        return CanJoinByShapes(context, *condition, outer, filter);
      })) {
    return nullptr;
  }
  std::erase_if(filter.expressions, [](const auto& condition) {
    return ReadsOuterRow(*condition);
  });
  if (filter.expressions.empty()) {
    *rows = std::move(filter.children[0]);
  }
  return duckdb::LogicalComparisonJoin::CreateJoin(
    context, type, duckdb::JoinRefType::REGULAR, std::move(join.children[0]),
    std::move(*rows),
    duckdb::BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND,
                                               std::move(on_both)));
}

std::optional<JoinType> AskedFor(const Expression& condition,
                                 duckdb::TableIndex mark) {
  const auto is_mark = [&](const Expression& expression) {
    return expression.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
           ReadsTable(expression, mark);
  };
  if (is_mark(condition)) {
    return JoinType::SEMI;
  }
  if (condition.GetExpressionType() == ExpressionType::OPERATOR_NOT &&
      is_mark(*downCast<duckdb::BoundOperatorExpression>(condition)
                 .GetChildren()[0])) {
    return JoinType::ANTI;
  }
  return std::nullopt;
}

bool PlanExists(duckdb::ClientContext& context, LogicalFilter& filter,
                Plan& plan) {
  auto& join = downCast<LogicalDependentJoin>(*plan);
  if (join.join_type != JoinType::MARK || join.condition) {
    return false;
  }
  const auto mark = join.mark_index;
  const auto asks = absl::c_find_if(filter.expressions, [&](const auto& part) {
    return ReadsTable(*part, mark);
  });
  if (asks == filter.expressions.end() ||
      absl::c_any_of(
        std::span{std::next(asks), filter.expressions.end()},
        [&](const auto& part) { return ReadsTable(*part, mark); })) {
    return false;
  }
  const auto type = AskedFor(**asks, mark);
  auto joined = type ? JoinRowsThatExist(context, join, *type) : nullptr;
  if (!joined) {
    return false;
  }
  plan = std::move(joined);
  filter.expressions.erase(asks);
  return true;
}

}  // namespace

void PlanSpatialSubqueries(duckdb::ClientContext& context, Plan& plan) {
  if (plan->type != LogicalOperatorType::LOGICAL_FILTER ||
      plan->children[0]->type != LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    return;
  }
  auto& filter = downCast<LogicalFilter>(*plan);
  LogicalFilter::SplitPredicates(filter.expressions);
  auto* below = &filter.children[0];
  while ((*below)->type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    PlanExists(context, filter, *below);
    below = &(*below)->children[0];
  }
  if (filter.expressions.empty()) {
    plan = std::move(filter.children[0]);
  }
}

}  // namespace sdb::optimizer
