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

#include "server/optimizer/distance_filters.hpp"

#include <cmath>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/optimizer/shape_condition.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/visitor.hpp"

namespace sdb::optimizer {
namespace {

using duckdb::BoundBetweenExpression;
using duckdb::BoundComparisonExpression;
using duckdb::BoundConstantExpression;
using duckdb::BoundFunctionExpression;
using duckdb::Expression;
using duckdb::ExpressionType;
using duckdb::LogicalTypeId;
using irs::utils::downCast;

std::unique_ptr<Expression> Constant(duckdb::Value value) {
  return std::make_unique<BoundConstantExpression>(std::move(value));
}

std::optional<double> LargestLimit(double limit, bool inclusive) noexcept {
  constexpr double kMost = 1e15;
  if (!(limit <= kMost)) {
    return std::nullopt;
  }
  const auto largest = inclusive ? limit : std::nextafter(limit, -1.0);
  return largest >= 0 ? std::optional{largest} : std::nullopt;
}

std::unique_ptr<Expression> AreWithin(duckdb::ClientContext& context,
                                      const Expression& distance,
                                      const Expression& limit, bool inclusive,
                                      bool& is_exact) {
  const auto* const number =
    BoundConstantExpression::TryGetNotNull(limit, LogicalTypeId::DOUBLE);
  const auto measured =
    number ? ShapeCondition::OfDistance(distance) : std::nullopt;
  if (!measured || measured->rule.within.empty()) {
    return nullptr;
  }
  auto farthest = LargestLimit(number->GetValue<double>(), inclusive);
  if (!farthest) {
    return nullptr;
  }
  const auto& rule = measured->rule;
  const bool on_globe = measured->IsOnGlobe();
  is_exact = !on_globe || rule.is_rounded;
  if (!is_exact) {
    constexpr double kRounding = 1e-8;
    *farthest += kRounding;
  }
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(measured->First().Copy());
  arguments.push_back(measured->Second().Copy());
  arguments.push_back(Constant(duckdb::Value::DOUBLE(*farthest)));
  if (on_globe) {
    arguments.push_back(
      rule.use_spheroid != 0
        ? measured->call->GetChildren()[rule.use_spheroid]->Copy()
        : Constant(duckdb::Value::BOOLEAN(rule.is_on_spheroid)));
  }
  return duckdb::BindBuiltinScalarExpression(context, std::string{rule.within},
                                             std::move(arguments));
}

std::unique_ptr<Expression> Both(std::unique_ptr<Expression> left,
                                 std::unique_ptr<Expression> right) {
  return std::make_unique<duckdb::BoundConjunctionExpression>(
    ExpressionType::CONJUNCTION_AND, std::move(left), std::move(right));
}

void SimplifyBetween(duckdb::ClientContext& context,
                     std::unique_ptr<Expression>& filter) {
  const auto& between = downCast<BoundFunctionExpression>(*filter);
  const auto& distance = BoundBetweenExpression::Input(between);
  bool is_exact = false;
  auto within =
    AreWithin(context, distance, BoundBetweenExpression::UpperBound(between),
              BoundBetweenExpression::UpperInclusive(between), is_exact);
  if (!within) {
    return;
  }
  filter =
    Both(std::move(within),
         is_exact ? BoundComparisonExpression::Create(
                      BoundBetweenExpression::LowerComparisonType(between),
                      distance.Copy(),
                      BoundBetweenExpression::LowerBound(between).Copy())
                  : std::move(filter));
}

void Simplify(duckdb::ClientContext& context,
              std::unique_ptr<Expression>& filter) {
  const auto type = filter->GetExpressionType();
  if (type == ExpressionType::CONJUNCTION_AND ||
      type == ExpressionType::CONJUNCTION_OR) {
    for (auto& part : downCast<duckdb::BoundConjunctionExpression>(*filter)
                        .GetChildrenMutable()) {
      Simplify(context, part);
    }
    return;
  }
  if (filter->IsVolatile()) {
    return;
  }
  if (type == ExpressionType::COMPARE_BETWEEN) {
    SimplifyBetween(context, filter);
    return;
  }
  if (!BoundComparisonExpression::IsComparison(*filter)) {
    return;
  }
  const auto [distance, limit, comparison] =
    BoundComparisonExpression::ConstantOnTheRight(
      downCast<BoundFunctionExpression>(*filter));
  const bool is_equal = comparison == ExpressionType::COMPARE_EQUAL;
  const bool inclusive =
    is_equal || comparison == ExpressionType::COMPARE_LESSTHANOREQUALTO;
  if (!inclusive && comparison != ExpressionType::COMPARE_LESSTHAN) {
    return;
  }
  bool is_exact = false;
  auto within = AreWithin(context, distance, limit, inclusive, is_exact);
  if (!within) {
    return;
  }
  const auto* const number =
    BoundConstantExpression::TryGetNotNull(limit, LogicalTypeId::DOUBLE);
  filter = is_exact && (!is_equal || number->GetValue<double>() == 0)
             ? std::move(within)
             : Both(std::move(within), std::move(filter));
}

void SimplifyCases(duckdb::ClientContext& context, Expression& expression) {
  if (expression.GetExpressionClass() == duckdb::ExpressionClass::BOUND_CASE) {
    for (auto& check : downCast<duckdb::BoundCaseExpression>(expression)
                         .CaseChecksMutable()) {
      Simplify(context, check.when_expr);
    }
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    expression, [&](std::unique_ptr<Expression>& child) {
      SimplifyCases(context, *child);
    });
}

void SimplifyConditions(duckdb::ClientContext& context,
                        duckdb::LogicalOperator& op) {
  const auto tells_null = [&] {
    return downCast<duckdb::LogicalJoin>(op).join_type ==
           duckdb::JoinType::MARK;
  };
  switch (op.type) {
    case duckdb::LogicalOperatorType::LOGICAL_FILTER:
      for (auto& filter : op.expressions) {
        Simplify(context, filter);
      }
      break;
    case duckdb::LogicalOperatorType::LOGICAL_ANY_JOIN:
      if (!tells_null()) {
        Simplify(context, downCast<duckdb::LogicalAnyJoin>(op).condition);
      }
      break;
    case duckdb::LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      for (auto& condition :
           downCast<duckdb::LogicalComparisonJoin>(op).conditions) {
        if (!condition.IsComparison() && !tells_null()) {
          Simplify(context, condition.JoinExpressionReference());
        }
      }
      break;
    default:
      break;
  }
}

}  // namespace

void SimplifyDistanceFilters(duckdb::ClientContext& context,
                             duckdb::LogicalOperator& op) {
  for (auto& child : op.children) {
    SimplifyDistanceFilters(context, *child);
  }
  SimplifyConditions(context, op);
  duckdb::LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* expression) {
      SimplifyCases(context, **expression);
    });
}

}  // namespace sdb::optimizer
