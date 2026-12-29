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

#include "server/optimizer/spatial_conditions.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <magic_enum/magic_enum.hpp>
#include <string_view>
#include <utility>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/distance_filters.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/filter.hpp"

namespace sdb::optimizer {
namespace {

using duckdb::BoundBetweenExpression;
using duckdb::BoundCastExpression;
using duckdb::BoundComparisonExpression;
using duckdb::BoundFunctionExpression;
using duckdb::Expression;
using duckdb::ExpressionClass;
using duckdb::ExpressionType;
using duckdb::LogicalOperatorType;
using irs::geo::Relation;
using irs::utils::downCast;

std::optional<ShapeQuestion> AskedByDistance(const Expression& distance,
                                             const Expression& limit) {
  const auto shapes = ShapeDistance::Of(distance);
  if (!shapes) {
    return std::nullopt;
  }
  return ShapeQuestion{.first = &shapes->first,
                       .second = &shapes->second,
                       .distance = &limit,
                       .use_spheroid = shapes->use_spheroid};
}

std::optional<ShapeQuestion> AskedByComparison(
  const BoundFunctionExpression& comparison) {
  const auto& left = BoundComparisonExpression::Left(comparison);
  const auto& right = BoundComparisonExpression::Right(comparison);
  switch (comparison.GetExpressionType()) {
    case ExpressionType::COMPARE_EQUAL: {
      const auto asked = AskedByDistance(left, right);
      return asked ? asked : AskedByDistance(right, left);
    }
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return AskedByDistance(left, right);
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return AskedByDistance(right, left);
    default:
      return std::nullopt;
  }
}

bool NeedsToMeet(const Expression& pattern) {
  using enum irs::geo::Location;
  const auto* const text = ConstantOf(pattern);
  const auto matrix =
    text ? irs::geo::IntersectionMatrix::Parse(duckdb::StringValue::Get(*text))
         : std::nullopt;
  const auto meet = [&](irs::geo::Location left, irs::geo::Location right) {
    const auto cell = matrix->At(left, right);
    return cell >= 0 || cell == irs::geo::IntersectionMatrix::kAny;
  };
  return matrix && (meet(Interior, Interior) || meet(Interior, Boundary) ||
                    meet(Boundary, Interior) || meet(Boundary, Boundary));
}

bool IsCheap(const Expression& condition) {
  if (condition.CanThrow() || condition.IsVolatile()) {
    return false;
  }
  const auto is_cheap = [](auto&& self, const Expression& part) -> bool {
    switch (part.GetExpressionClass()) {
      case ExpressionClass::BOUND_COLUMN_REF:
      case ExpressionClass::BOUND_CONSTANT:
        return duckdb::TypeIsConstantSize(part.GetReturnType().InternalType());
      case ExpressionClass::BOUND_FUNCTION:
        if (!BoundComparisonExpression::IsComparison(part) &&
            part.GetExpressionType() != ExpressionType::COMPARE_BETWEEN &&
            !BoundCastExpression::IsCast(part)) {
          return false;
        }
        break;
      case ExpressionClass::BOUND_CONJUNCTION:
      case ExpressionClass::BOUND_OPERATOR:
        break;
      default:
        return false;
    }
    bool all = true;
    duckdb::ExpressionIterator::EnumerateChildren(
      part, [&](const Expression& child) { all = all && self(self, child); });
    return all;
  };
  return is_cheap(is_cheap, condition);
}

}  // namespace

const BoundFunctionExpression* AsCall(const Expression& expression) {
  return expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION
           ? &downCast<BoundFunctionExpression>(expression)
           : nullptr;
}

const duckdb::Value* ConstantOf(const Expression& expression) {
  if (expression.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return nullptr;
  }
  const auto& value =
    downCast<duckdb::BoundConstantExpression>(expression).GetValue();
  return value.IsNull() ? nullptr : &value;
}

std::optional<ShapeQuestion> ShapeQuestion::Of(const Expression& condition) {
  if (condition.IsVolatile()) {
    return std::nullopt;
  }
  const auto* call = AsCall(condition);
  const bool is_negated =
    condition.GetExpressionType() == ExpressionType::OPERATOR_NOT;
  if (is_negated) {
    call = AsCall(
      *downCast<duckdb::BoundOperatorExpression>(condition).GetChildren()[0]);
  }
  if (!call) {
    return std::nullopt;
  }
  if (!is_negated && BoundComparisonExpression::IsComparison(*call)) {
    return AskedByComparison(*call);
  }
  if (!is_negated &&
      call->GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
    return AskedByDistance(BoundBetweenExpression::Input(*call),
                           BoundBetweenExpression::UpperBound(*call));
  }
  const auto& arguments = call->GetChildren();
  if (arguments.size() < 2 ||
      !duckdb::GeoType::IsGeo(arguments[0]->GetReturnType()) ||
      !duckdb::GeoType::IsGeo(arguments[1]->GetReturnType())) {
    return std::nullopt;
  }
  ShapeQuestion asked{.first = arguments[0].get(),
                      .second = arguments[1].get()};
  const std::string_view name = call->Function().GetPrimaryName();
  if (is_negated) {
    if (name != "st_disjoint") {
      return std::nullopt;
    }
    asked.relation = Relation::Intersects;
    asked.decides = true;
    return asked;
  }
  if (name == "st_dwithin" || name == "st_3ddwithin" ||
      name == "st_dfullywithin" || name == "st_3ddfullywithin") {
    asked.distance = arguments[2].get();
    asked.use_spheroid = arguments.size() > 3 ? arguments[3].get() : nullptr;
    asked.decides = name == "st_dwithin";
    return asked;
  }
  if (name == "geometry_overlaps" || name == "geometry_overlaps_nd" ||
      name == "st_intersects_extent" || name == "st_3dintersects" ||
      (name == "st_relate" && arguments.size() == 3 &&
       NeedsToMeet(*arguments[2]))) {
    return asked;
  }
  if (!name.starts_with("st_") || arguments.size() != 2) {
    return std::nullopt;
  }
  asked.relation = magic_enum::enum_cast<Relation>(
    absl::StripPrefix(name, "st_"), magic_enum::case_insensitive);
  asked.decides = true;
  return asked.relation && *asked.relation != Relation::Disjoint
           ? std::optional{asked}
           : std::nullopt;
}

bool IsBetterByKeys(duckdb::ClientContext& context,
                    duckdb::LogicalComparisonJoin& join) {
  duckdb::idx_t ranges = 0;
  if (!join.HasEquality(ranges)) {
    return false;
  }
  constexpr duckdb::idx_t kPairsPerRow = 4;
  const auto rows = join.children[0]->EstimateCardinality(context) +
                    join.children[1]->EstimateCardinality(context);
  return join.EstimateCardinality(context) <= kPairsPerRow * rows;
}

std::vector<std::unique_ptr<Expression>> TakeConditions(
  duckdb::LogicalJoin& join) {
  std::vector<std::unique_ptr<Expression>> conditions;
  if (join.type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
    conditions.push_back(
      std::move(downCast<duckdb::LogicalAnyJoin>(join).condition));
  } else {
    for (auto& condition :
         downCast<duckdb::LogicalComparisonJoin>(join).conditions) {
      conditions.push_back(
        duckdb::JoinCondition::CreateExpression(std::move(condition)));
    }
  }
  duckdb::LogicalFilter::SplitPredicates(conditions);
  return conditions;
}

void AddCondition(duckdb::SpatialJoinConditions& conditions,
                  std::unique_ptr<Expression> condition, bool is_decided) {
  auto& [left, right, rule, cheap, costly, counted, text] = conditions;
  absl::StrAppend(&text, text.empty() ? "" : "\n",
                  condition->GetName().GetIdentifierName());
  if (!is_decided) {
    (IsCheap(*condition) ? cheap : costly).push_back(std::move(condition));
  }
}

void SwapSides(duckdb::LogicalJoin& join) {
  std::swap(join.children[0], join.children[1]);
  std::swap(join.left_projection_map, join.right_projection_map);
  join.join_type = duckdb::InverseJoinType(join.join_type);
}

}  // namespace sdb::optimizer
