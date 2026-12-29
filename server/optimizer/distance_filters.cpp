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
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/operator/any_join.hpp"

namespace sdb::optimizer {
namespace {

using duckdb::BoundBetweenExpression;
using duckdb::BoundComparisonExpression;
using duckdb::BoundFunctionExpression;
using duckdb::Expression;
using duckdb::ExpressionType;
using duckdb::GeoType;
using duckdb::LogicalTypeId;
using irs::utils::downCast;

std::optional<double> NumberOf(const Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONSTANT) {
    return std::nullopt;
  }
  const auto& value =
    downCast<duckdb::BoundConstantExpression>(expr).GetValue();
  if (value.IsNull() || value.type().id() != LogicalTypeId::DOUBLE) {
    return std::nullopt;
  }
  return value.GetValue<double>();
}

std::unique_ptr<Expression> Constant(duckdb::Value value) {
  return std::make_unique<duckdb::BoundConstantExpression>(std::move(value));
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
  const auto number = NumberOf(limit);
  if (!number) {
    return nullptr;
  }
  const auto shapes = ShapeDistance::Of(distance);
  if (!shapes) {
    return nullptr;
  }
  auto farthest = LargestLimit(*number, inclusive);
  if (!farthest) {
    return nullptr;
  }
  is_exact = !shapes->on_globe || shapes->is_rounded;
  if (!is_exact) {
    constexpr double kRounding = 1e-8;
    *farthest += kRounding;
  }
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(shapes->first.Copy());
  arguments.push_back(shapes->second.Copy());
  arguments.push_back(Constant(duckdb::Value::DOUBLE(*farthest)));
  if (shapes->on_globe) {
    arguments.push_back(shapes->use_spheroid
                          ? shapes->use_spheroid->Copy()
                          : Constant(duckdb::Value::BOOLEAN(false)));
  }
  return duckdb::BindBuiltinScalarExpression(context, "st_dwithin",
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
  if (type == ExpressionType::CONJUNCTION_AND) {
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
  filter = is_exact && (!is_equal || NumberOf(limit) == 0)
             ? std::move(within)
             : Both(std::move(within), std::move(filter));
}

}  // namespace

std::optional<ShapeDistance> ShapeDistance::Of(const Expression& expression) {
  if (expression.GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_FUNCTION) {
    return std::nullopt;
  }
  const auto& call = downCast<BoundFunctionExpression>(expression);
  const auto& operands = call.GetChildren();
  if (operands.size() < 2 || !GeoType::IsGeo(operands[0]->GetReturnType()) ||
      !GeoType::IsGeo(operands[1]->GetReturnType())) {
    return std::nullopt;
  }
  const bool on_globe =
    operands[0]->GetReturnType().id() == LogicalTypeId::GEOGRAPHY;
  const std::string_view name = call.Function().GetPrimaryName();
  const bool is_distance = name == "st_distance";
  const bool is_on_sphere =
    on_globe && name == "st_distancesphere" && operands.size() == 2;
  if (!is_distance && !is_on_sphere && name != "geometry_distance_centroid") {
    return std::nullopt;
  }
  return ShapeDistance{
    .first = *operands[0],
    .second = *operands[1],
    .use_spheroid = on_globe && is_distance ? operands[2].get() : nullptr,
    .on_globe = on_globe,
    .is_rounded = on_globe && (is_distance || is_on_sphere),
  };
}

void SimplifyDistanceFilters(duckdb::ClientContext& context,
                             duckdb::LogicalOperator& op) {
  for (auto& child : op.children) {
    SimplifyDistanceFilters(context, *child);
  }
  if (op.type == duckdb::LogicalOperatorType::LOGICAL_FILTER) {
    for (auto& filter : op.expressions) {
      Simplify(context, filter);
    }
  } else if (op.type == duckdb::LogicalOperatorType::LOGICAL_ANY_JOIN) {
    Simplify(context, downCast<duckdb::LogicalAnyJoin>(op).condition);
  }
}

}  // namespace sdb::optimizer
