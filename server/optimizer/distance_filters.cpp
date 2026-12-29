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

std::unique_ptr<Expression> AreWithin(duckdb::ClientContext& context,
                                      const Expression& distance,
                                      const Expression& limit, bool inclusive) {
  const auto number = NumberOf(limit);
  if (!number || distance.GetExpressionClass() !=
                   duckdb::ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  const auto& call = downCast<BoundFunctionExpression>(distance);
  const auto& operands = call.GetChildren();
  if (operands.size() < 2 || !GeoType::IsGeo(operands[0]->GetReturnType()) ||
      !GeoType::IsGeo(operands[1]->GetReturnType())) {
    return nullptr;
  }
  const bool on_globe =
    operands[0]->GetReturnType().id() == LogicalTypeId::GEOGRAPHY;
  const std::string_view name = call.Function().GetPrimaryName();
  const bool is_distance = name == "st_distance";
  const bool is_on_sphere =
    on_globe && name == "st_distancesphere" && operands.size() == 2;
  if (!is_distance && !is_on_sphere && name != "geometry_distance_centroid") {
    return nullptr;
  }
  const auto farthest = duckdb::FarthestWithin(
    *number, inclusive, /*rounded=*/on_globe && (is_distance || is_on_sphere));
  if (!farthest) {
    return nullptr;
  }
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(operands[0]->Copy());
  arguments.push_back(operands[1]->Copy());
  arguments.push_back(Constant(duckdb::Value::DOUBLE(*farthest)));
  if (on_globe) {
    arguments.push_back(is_distance ? operands[2]->Copy()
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
  auto within =
    AreWithin(context, distance, BoundBetweenExpression::UpperBound(between),
              BoundBetweenExpression::UpperInclusive(between));
  if (within) {
    filter = Both(
      std::move(within),
      BoundComparisonExpression::Create(
        BoundBetweenExpression::LowerComparisonType(between), distance.Copy(),
        BoundBetweenExpression::LowerBound(between).Copy()));
  }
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
  auto within = AreWithin(context, distance, limit, inclusive);
  if (!within) {
    return;
  }
  filter = is_equal && NumberOf(limit) != 0
             ? Both(std::move(within), std::move(filter))
             : std::move(within);
}

}  // namespace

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
