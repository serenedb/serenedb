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

#include "server/optimizer/shape_condition.hpp"

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/operator.hpp"

namespace sdb::optimizer {
namespace {

using duckdb::BoundBetweenExpression;
using duckdb::BoundComparisonExpression;
using duckdb::BoundConstantExpression;
using duckdb::BoundFunctionExpression;
using duckdb::Expression;
using duckdb::ExpressionType;
using irs::geo::PairRule;
using irs::utils::downCast;

bool IsShape(const Expression& expression) {
  return duckdb::GeoType::IsGeo(expression.GetReturnType());
}

std::optional<ShapeCondition> OfCall(const Expression& expression) {
  if (expression.GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_FUNCTION) {
    return std::nullopt;
  }
  const auto& call = downCast<BoundFunctionExpression>(expression);
  const auto* const rule = call.Function().GetPairRule();
  return rule ? std::optional{ShapeCondition{.call = &call, .rule = *rule}}
              : std::nullopt;
}

bool AsksToMeet(const Expression& pattern) {
  const auto* const text = BoundConstantExpression::TryGetText(pattern);
  const auto matrix =
    text ? irs::geo::IntersectionMatrix::Parse(*text) : std::nullopt;
  return matrix && matrix->AsksToMeet();
}

std::optional<ShapeCondition> OfComparison(const Expression& distance,
                                           const Expression& limit,
                                           ExpressionType type) {
  auto found = ShapeCondition::OfDistance(distance);
  if (!found) {
    return std::nullopt;
  }
  switch (type) {
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      break;
    case ExpressionType::COMPARE_LESSTHAN:
      found->is_strict = true;
      break;
    case ExpressionType::COMPARE_EQUAL:
      found->is_compared_exactly = true;
      break;
    case ExpressionType::COMPARE_GREATERTHAN:
      found->is_near_when_true = false;
      break;
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      found->is_near_when_true = false;
      found->is_strict = true;
      break;
    case ExpressionType::COMPARE_NOTEQUAL:
      found->is_near_when_true = false;
      found->is_compared_exactly = true;
      break;
    default:
      return std::nullopt;
  }
  found->farthest = &limit;
  found->is_comparison = true;
  return found;
}

std::optional<ShapeCondition> OfComparison(
  const BoundFunctionExpression& comparison) {
  const auto& left = BoundComparisonExpression::Left(comparison);
  const auto& right = BoundComparisonExpression::Right(comparison);
  const auto type = comparison.GetExpressionType();
  if (auto found = OfComparison(left, right, type)) {
    return found;
  }
  if (auto found =
        OfComparison(right, left, duckdb::FlipComparisonExpression(type))) {
    return found;
  }
  const bool is_equal = type == ExpressionType::COMPARE_EQUAL;
  if (!IsShape(left) || !IsShape(right) ||
      (!is_equal && type != ExpressionType::COMPARE_NOTEQUAL)) {
    return std::nullopt;
  }
  return ShapeCondition{
    .call = &comparison,
    .rule = {.boxes = irs::geo::BoxRule::Same},
    .is_near_when_true = is_equal,
    .is_comparison = true,
    .is_compared_exactly = true,
  };
}

}  // namespace

std::optional<ShapeCondition> ShapeCondition::OfDistance(
  const Expression& distance) {
  const auto found = OfCall(distance);
  return found && found->rule.answer == PairRule::Answer::Distance
           ? found
           : std::nullopt;
}

std::optional<ShapeCondition> ShapeCondition::Of(const Expression& condition) {
  if (condition.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
    const auto& between = downCast<BoundFunctionExpression>(condition);
    auto found = OfDistance(BoundBetweenExpression::Input(between));
    if (found) {
      found->farthest = &BoundBetweenExpression::UpperBound(between);
      found->is_comparison = true;
      found->is_compared_exactly = true;
    }
    return found;
  }
  if (BoundComparisonExpression::IsComparison(condition)) {
    return OfComparison(downCast<BoundFunctionExpression>(condition));
  }
  auto found = OfCall(condition);
  if (!found || found->rule.answer == PairRule::Answer::Distance) {
    return std::nullopt;
  }
  const auto& arguments = found->call->GetChildren();
  const auto& rule = found->rule;
  if (rule.pattern != 0 && !AsksToMeet(*arguments[rule.pattern])) {
    return std::nullopt;
  }
  if (rule.farthest != 0) {
    found->farthest = arguments[rule.farthest].get();
  }
  found->is_near_when_true = rule.answer == PairRule::Answer::AreNear;
  return found;
}

bool ShapeCondition::IsOnGlobe() const {
  return First().GetReturnType().id() == duckdb::LogicalTypeId::GEOGRAPHY;
}

std::optional<irs::geo::Globe> ShapeCondition::OwnGlobe() const {
  if (rule.radius == 0) {
    return irs::geo::Globe{duckdb::SpheroidOf(First().GetReturnType())};
  }
  const auto* const radius = BoundConstantExpression::TryGetNotNull(
    *call->GetChildren()[rule.radius], duckdb::LogicalTypeId::DOUBLE);
  const auto length = radius ? radius->GetValue<double>() : 0;
  return length > 0 ? std::optional{irs::geo::Globe{{length, 0}}}
                    : std::nullopt;
}

std::optional<bool> ShapeCondition::UseSpheroid() const {
  if (rule.use_spheroid == 0 || !IsOnGlobe()) {
    return rule.is_on_spheroid;
  }
  return BoundConstantExpression::TryGetBoolean(
    *call->GetChildren()[rule.use_spheroid]);
}

}  // namespace sdb::optimizer
