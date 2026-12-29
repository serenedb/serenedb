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

#include "server/optimizer/spatial_join.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/optimizer/distance_filters.hpp"
#include "server/optimizer/join_filter_pushdown.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/join_side.hpp"
#include "server/planner/operator/spatial_join.hpp"

namespace sdb::optimizer {
namespace {

using duckdb::BoundBetweenExpression;
using duckdb::BoundCastExpression;
using duckdb::BoundComparisonExpression;
using duckdb::BoundFunctionExpression;
using duckdb::Expression;
using duckdb::ExpressionClass;
using duckdb::ExpressionType;
using duckdb::JoinSide;
using duckdb::JoinType;
using duckdb::LogicalOperatorType;
using duckdb::LogicalType;
using duckdb::LogicalTypeId;
using irs::geo::Relation;
using irs::utils::downCast;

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

template<typename OnConjunct>
void ForEachConjunct(const Expression& condition, OnConjunct&& on_conjunct) {
  if (condition.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
    on_conjunct(condition);
    return;
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    condition,
    [&](const Expression& child) { ForEachConjunct(child, on_conjunct); });
}

struct Question {
  static std::optional<Question> Of(const Expression& condition);

  const Expression* first;
  const Expression* second;
  const Expression* distance = nullptr;
  const Expression* use_spheroid = nullptr;
  std::optional<Relation> relation;
  bool decides = false;
};

std::optional<Question> AskedByDistance(const Expression& distance,
                                        const Expression& limit) {
  const auto shapes = ShapeDistance::Of(distance);
  if (!shapes) {
    return std::nullopt;
  }
  return Question{.first = &shapes->first,
                  .second = &shapes->second,
                  .distance = &limit,
                  .use_spheroid = shapes->use_spheroid};
}

std::optional<Question> AskedByComparison(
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

std::optional<Question> Question::Of(const Expression& condition) {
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
  Question asked{.first = arguments[0].get(), .second = arguments[1].get()};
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

struct Key {
  int Rank() const noexcept {
    return !conditions.rule.decides ? 2 : conditions.rule.relation ? 0 : 1;
  }

  duckdb::SpatialJoinConditions conditions;
  const Expression* condition;
};

class KeyFinder {
 public:
  KeyFinder(duckdb::ClientContext& context, duckdb::LogicalJoin& join)
    : _context{context} {
    duckdb::LogicalJoin::GetTableReferences(*join.children[0], _left);
    duckdb::LogicalJoin::GetTableReferences(*join.children[1], _right);
  }

  void Look(const Expression& condition) {
    auto key = KeyOf(condition);
    if (key && (!_best || key->Rank() < _best->Rank())) {
      _best = std::move(key);
    }
  }

  std::optional<Key>& Best() noexcept { return _best; }

 private:
  JoinSide SideOf(const Expression& expression) const {
    return JoinSide::GetCurrentJoinSide(expression, _left, _right);
  }

  bool AreApart(const Expression& first, const Expression& second) const {
    const auto side = SideOf(first);
    const auto other = SideOf(second);
    return (side == JoinSide::LEFT && other == JoinSide::RIGHT) ||
           (side == JoinSide::RIGHT && other == JoinSide::LEFT);
  }

  std::optional<Key> KeyOf(const Expression& condition) const {
    const auto asked = Question::Of(condition);
    if (!asked || !AreApart(*asked->first, *asked->second)) {
      return std::nullopt;
    }
    Key key{.condition = &condition};
    auto& [left, right, rule, cheap, costly, text] = key.conditions;
    const bool in_order = SideOf(*asked->first) == JoinSide::LEFT;
    left.shape = (in_order ? asked->first : asked->second)->Copy();
    right.shape = (in_order ? asked->second : asked->first)->Copy();
    rule.decides = asked->decides;
    if (asked->relation) {
      rule.relation =
        in_order ? *asked->relation : irs::geo::Mirrored(*asked->relation);
    }
    const auto& type = asked->first->GetReturnType();
    if (type.id() == LogicalTypeId::GEOGRAPHY) {
      rule.globe.emplace(duckdb::SpheroidOf(type));
      const auto* const use_spheroid =
        asked->use_spheroid ? ConstantOf(*asked->use_spheroid) : nullptr;
      rule.use_spheroid = use_spheroid ? use_spheroid->GetValue<bool>()
                                       : asked->use_spheroid != nullptr;
      rule.decides &= !asked->use_spheroid || use_spheroid;
    }
    if (asked->distance && !AddDistance(*asked->distance, key.conditions)) {
      return std::nullopt;
    }
    return key;
  }

  bool AddDistance(const Expression& distance,
                   duckdb::SpatialJoinConditions& key) const {
    if (distance.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
      const auto* const value = ConstantOf(distance);
      if (value) {
        key.rule.distance = value->GetValue<double>();
      }
      return value;
    }
    if (const auto side = SideOf(distance); side != JoinSide::BOTH) {
      (side == JoinSide::LEFT ? key.left : key.right).distance =
        AsDouble(distance);
      return true;
    }
    const auto* sum = &distance;
    while (BoundCastExpression::IsCast(*sum)) {
      sum =
        &BoundCastExpression::Child(downCast<BoundFunctionExpression>(*sum));
    }
    const auto* const call = AsCall(*sum);
    if (!call || call->Function().GetPrimaryName() != "+" ||
        call->GetChildren().size() != 2 ||
        !AreApart(*call->GetChildren()[0], *call->GetChildren()[1])) {
      return false;
    }
    const bool is_exact = sum->GetReturnType().id() == LogicalTypeId::DOUBLE;
    key.rule.decides &= is_exact;
    for (const auto& part : call->GetChildren()) {
      auto& side = SideOf(*part) == JoinSide::LEFT ? key.left : key.right;
      side.distance = is_exact ? part->Copy() : Widened(AsDouble(*part));
    }
    return true;
  }

  std::unique_ptr<Expression> AsDouble(const Expression& number) const {
    return BoundCastExpression::AddCastToType(_context, number.Copy(),
                                              LogicalType::DOUBLE);
  }

  std::unique_ptr<Expression> Widened(
    std::unique_ptr<Expression> number) const {
    constexpr double kRounding = 1 + 1e-6;
    std::vector<std::unique_ptr<Expression>> factors;
    factors.push_back(std::move(number));
    factors.push_back(std::make_unique<duckdb::BoundConstantExpression>(
      duckdb::Value::DOUBLE(kRounding)));
    return duckdb::BindBuiltinScalarExpression(_context, "*",
                                               std::move(factors));
  }

  duckdb::ClientContext& _context;
  irs::containers::FlatHashSet<duckdb::TableIndex> _left;
  irs::containers::FlatHashSet<duckdb::TableIndex> _right;
  std::optional<Key> _best;
};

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

bool CanBeSpatial(JoinType type) {
  switch (type) {
    case JoinType::INNER:
    case JoinType::LEFT:
    case JoinType::RIGHT:
    case JoinType::OUTER:
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
      return true;
    default:
      return false;
  }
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

std::vector<duckdb::SpatialFilterTarget> FilterTargets(
  duckdb::LogicalJoin& join, const duckdb::SpatialJoinConditions& conditions) {
  std::vector<duckdb::SpatialFilterTarget> targets;
  if (conditions.rule.globe || conditions.left.distance ||
      join.join_type == JoinType::LEFT || join.join_type == JoinType::OUTER ||
      join.join_type == JoinType::ANTI) {
    return targets;
  }
  const auto* shape = conditions.left.shape.get();
  while (BoundCastExpression::IsCast(*shape)) {
    shape =
      &BoundCastExpression::Child(downCast<BoundFunctionExpression>(*shape));
    if (shape->GetReturnType().id() != LogicalTypeId::GEOMETRY) {
      return targets;
    }
  }
  if (shape->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
    return targets;
  }
  for (const auto& [get, columns] :
       duckdb::JoinFilterPushdownOptimizer::GetPushdownFilterTargets(
         *join.children[0],
         downCast<duckdb::BoundColumnRefExpression>(*shape).Binding())) {
    for (const auto& column : columns) {
      if (column.storage_type.id() != LogicalTypeId::GEOMETRY) {
        continue;
      }
      auto& filters = get.dynamic_filters;
      if (!filters) {
        filters = std::make_shared<duckdb::DynamicTableFilterSet>();
      }
      targets.push_back(
        {filters, column.probe_column_index.column_index, column.storage_type});
    }
  }
  return targets;
}

void SwapSides(duckdb::LogicalJoin& join) {
  std::swap(join.children[0], join.children[1]);
  std::swap(join.left_projection_map, join.right_projection_map);
  join.join_type = duckdb::InverseJoinType(join.join_type);
}

void PlanSpatialJoin(duckdb::ClientContext& context,
                     std::unique_ptr<duckdb::LogicalOperator>& plan) {
  if (plan->type != LogicalOperatorType::LOGICAL_ANY_JOIN &&
      plan->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return;
  }
  auto& join = downCast<duckdb::LogicalJoin>(*plan);
  if (!CanBeSpatial(join.join_type)) {
    return;
  }
  const bool swaps =
    (join.join_type == JoinType::SEMI || join.join_type == JoinType::ANTI) &&
    join.children[0]->EstimateCardinality(context) <
      join.children[1]->EstimateCardinality(context);
  if (swaps) {
    SwapSides(join);
  }
  KeyFinder keys{context, join};
  const auto look = [&](const Expression& condition) { keys.Look(condition); };
  if (join.type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
    ForEachConjunct(*downCast<duckdb::LogicalAnyJoin>(join).condition, look);
  } else {
    for (const auto& condition :
         downCast<duckdb::LogicalComparisonJoin>(join).conditions) {
      if (!condition.IsComparison()) {
        ForEachConjunct(condition.GetJoinExpression(), look);
      }
    }
  }
  auto& key = keys.Best();
  if (!key || (join.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
               IsBetterByKeys(context,
                              downCast<duckdb::LogicalComparisonJoin>(join)))) {
    if (swaps) {
      SwapSides(join);
    }
    return;
  }
  auto& found = key->conditions;
  for (auto& condition : TakeConditions(join)) {
    absl::StrAppend(&found.text, found.text.empty() ? "" : "\n",
                    condition->GetName().GetIdentifierName());
    if (condition.get() != key->condition || !found.rule.decides) {
      auto& group = IsCheap(*condition) ? found.cheap : found.costly;
      group.push_back(std::move(condition));
    }
  }
  auto spatial = std::make_unique<duckdb::LogicalSpatialJoin>(join.join_type,
                                                              std::move(found));
  spatial->filter_targets = FilterTargets(join, spatial->conditions);
  spatial->children = std::move(join.children);
  spatial->types = std::move(join.types);
  duckdb::LogicalJoin::MoveJoinState(join, *spatial);
  plan = std::move(spatial);
}

}  // namespace

void PlanSpatialJoins(duckdb::ClientContext& context,
                      std::unique_ptr<duckdb::LogicalOperator>& plan) {
  PlanSpatialJoin(context, plan);
  for (auto& child : plan->children) {
    PlanSpatialJoins(context, child);
  }
}

}  // namespace sdb::optimizer
