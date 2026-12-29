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
#include "server/optimizer/nearest_join.hpp"
#include "server/optimizer/spatial_conditions.hpp"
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

struct Key {
  int Rank() const noexcept {
    return !conditions.rule.decides ? 2 : conditions.rule.relation ? 0 : 1;
  }

  duckdb::SpatialJoinConditions conditions;
  const Expression* condition;
};

class KeyFinder {
 public:
  KeyFinder(duckdb::ClientContext& context, duckdb::LogicalOperator& left,
            duckdb::LogicalOperator& right)
    : _context{context} {
    duckdb::LogicalJoin::GetTableReferences(left, _left);
    duckdb::LogicalJoin::GetTableReferences(right, _right);
  }

  void Look(const Expression& condition) {
    ForEachConjunct(condition, [&](const Expression& conjunct) {
      auto key = KeyOf(conjunct);
      if (key && (!_best || key->Rank() < _best->Rank())) {
        _best = std::move(key);
      }
    });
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
    const auto asked = ShapeQuestion::Of(condition);
    if (!asked || !AreApart(*asked->first, *asked->second)) {
      return std::nullopt;
    }
    Key key{.condition = &condition};
    auto& [left, right, rule, cheap, costly, counted, text] = key.conditions;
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
  KeyFinder keys{context, *join.children[0], *join.children[1]};
  if (join.type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
    keys.Look(*downCast<duckdb::LogicalAnyJoin>(join).condition);
  } else {
    for (const auto& condition :
         downCast<duckdb::LogicalComparisonJoin>(join).conditions) {
      if (!condition.IsComparison()) {
        keys.Look(condition.GetJoinExpression());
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
    const bool is_decided = condition.get() == key->condition;
    AddCondition(found, std::move(condition), is_decided && found.rule.decides);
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

bool CanJoinByShapes(duckdb::ClientContext& context,
                     const Expression& condition, duckdb::LogicalOperator& left,
                     duckdb::LogicalOperator& right) {
  KeyFinder keys{context, left, right};
  keys.Look(condition);
  return keys.Best().has_value();
}

void PlanSpatialJoins(duckdb::ClientContext& context,
                      std::unique_ptr<duckdb::LogicalOperator>& plan) {
  PlanNearestJoin(context, *plan);
  PlanSpatialJoin(context, plan);
  for (auto& child : plan->children) {
    PlanSpatialJoins(context, child);
  }
}

}  // namespace sdb::optimizer
