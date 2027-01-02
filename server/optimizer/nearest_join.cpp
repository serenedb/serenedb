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

#include "server/optimizer/nearest_join.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/shape_condition.hpp"
#include "server/optimizer/spatial_conditions.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/join_side.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/spatial_join.hpp"
#include "server/planner/operator/window.hpp"

namespace sdb::optimizer {
namespace {

using duckdb::BoundColumnRefExpression;
using duckdb::BoundComparisonExpression;
using duckdb::BoundFunctionExpression;
using duckdb::Expression;
using duckdb::ExpressionClass;
using duckdb::ExpressionType;
using duckdb::JoinSide;
using duckdb::JoinType;
using duckdb::LogicalOperator;
using duckdb::LogicalOperatorType;
using duckdb::LogicalProjection;
using irs::geo::Extent;
using irs::utils::downCast;

using Expressions = std::vector<std::unique_ptr<Expression>>;

void Inline(std::unique_ptr<Expression>& expression,
            const LogicalProjection& projection) {
  if (expression->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    const auto& ref = downCast<BoundColumnRefExpression>(*expression);
    if (ref.Binding().table_index == projection.table_index) {
      expression = projection.GetExpression(ref.Binding()).Copy();
    }
    return;
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    *expression,
    [&](std::unique_ptr<Expression>& child) { Inline(child, projection); });
}

class RowsBelow {
 public:
  explicit RowsBelow(std::unique_ptr<LogicalOperator>& plan) : _join{&plan} {
    while ((*_join)->type == LogicalOperatorType::LOGICAL_PROJECTION) {
      _projections.push_back(&downCast<LogicalProjection>(**_join));
      _join = &(*_join)->children[0];
    }
  }

  std::unique_ptr<LogicalOperator>& Join() const noexcept { return *_join; }

  bool ArePairs() const {
    if (absl::c_any_of(_projections, [](const auto* projection) {
          return projection->HasOwnVolatileExpressions();
        })) {
      return false;
    }
    switch ((*_join)->type) {
      case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
        return true;
      case LogicalOperatorType::LOGICAL_ANY_JOIN:
      case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
        return downCast<duckdb::LogicalJoin>(**_join).join_type ==
               JoinType::INNER;
      default:
        return false;
    }
  }

  std::unique_ptr<Expression> Read(const Expression& expression) const {
    auto result = expression.Copy();
    for (const auto* projection : _projections) {
      Inline(result, *projection);
    }
    return result;
  }

 private:
  std::vector<const LogicalProjection*> _projections;
  std::unique_ptr<LogicalOperator>* _join;
};

struct NearestRows {
  bool Agree(const Expression& other) const {
    return !distance || distance->Equals(other);
  }

  std::unique_ptr<Expression> distance;
  uint32_t count = 0;
  bool wants_all_ties = false;
  Expressions groups;
  Expressions counted;
};

std::optional<uint32_t> CountOf(const Expression& expression) {
  const auto* const value =
    duckdb::BoundConstantExpression::TryGetNotNull(expression);
  if (!value || !value->type().IsIntegral()) {
    return std::nullopt;
  }
  const auto rows = value->GetValue<int64_t>();
  return rows > 0 && rows < std::numeric_limits<uint32_t>::max()
           ? std::optional{static_cast<uint32_t>(rows)}
           : std::nullopt;
}

bool IsNeverNull(const Expression& expression) {
  return expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
         downCast<BoundFunctionExpression>(expression)
             .Function()
             .GetPrimaryName() == "struct_pack";
}

std::unique_ptr<Expression> IsNotNull(std::unique_ptr<Expression> expression) {
  return std::make_unique<duckdb::BoundOperatorExpression>(
    ExpressionType::OPERATOR_IS_NOT_NULL, std::move(expression));
}

std::optional<NearestRows> WantedBy(const duckdb::LogicalAggregate& aggregate,
                                    const RowsBelow& rows) {
  if (aggregate.grouping_sets.size() > 1 || aggregate.expressions.empty()) {
    return std::nullopt;
  }
  NearestRows wanted;
  for (const auto& expression : aggregate.expressions) {
    const auto& call = downCast<duckdb::BoundAggregateExpression>(*expression);
    const auto& arguments = call.GetChildren();
    const auto& name = call.Function().GetName();
    const bool is_least = name == "min" && arguments.size() == 1;
    const bool is_row = (name == "arg_min" || name == "arg_min_null" ||
                         name == "arg_min_nulls_last") &&
                        (arguments.size() == 2 || arguments.size() == 3);
    if ((!is_least && !is_row) || call.GetFilter() || call.GetOrderBys()) {
      return std::nullopt;
    }
    auto distance = rows.Read(*arguments[is_least ? 0 : 1]);
    if (!wanted.Agree(*distance)) {
      return std::nullopt;
    }
    wanted.distance = std::move(distance);
    const auto count = arguments.size() == 3
                         ? CountOf(*rows.Read(*arguments[2]))
                         : std::optional<uint32_t>{1};
    if (!count) {
      return std::nullopt;
    }
    wanted.count = std::max(wanted.count, *count);
    if (name == "arg_min") {
      auto row = rows.Read(*arguments[0]);
      if (!IsNeverNull(*row)) {
        wanted.counted.push_back(IsNotNull(std::move(row)));
      }
    }
  }
  for (const auto& group : aggregate.groups) {
    wanted.groups.push_back(rows.Read(*group));
  }
  return wanted;
}

std::optional<uint32_t> MostRows(const duckdb::LogicalFilter& filter,
                                 duckdb::TableIndex window) {
  std::optional<uint32_t> most;
  for (const auto& condition : filter.expressions) {
    if (condition->GetExpressionType() !=
          ExpressionType::COMPARE_LESSTHANOREQUALTO &&
        condition->GetExpressionType() != ExpressionType::COMPARE_LESSTHAN &&
        condition->GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
      continue;
    }
    const auto& comparison = downCast<BoundFunctionExpression>(*condition);
    const auto& number = BoundComparisonExpression::Left(comparison);
    if (number.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
        downCast<BoundColumnRefExpression>(number).Binding().table_index !=
          window) {
      continue;
    }
    if (const auto count =
          CountOf(BoundComparisonExpression::Right(comparison))) {
      most = std::min(most.value_or(*count), *count);
    }
  }
  return most;
}

std::optional<NearestRows> WantedBy(const duckdb::LogicalFilter& filter,
                                    const duckdb::LogicalWindow& window,
                                    const RowsBelow& rows) {
  if (window.expressions.size() != 1) {
    return std::nullopt;
  }
  const auto& call =
    downCast<duckdb::BoundWindowExpression>(*window.expressions[0]);
  const auto& orders = call.OrderBy();
  if (!call.WindowFunction() || orders.empty() || !call.ArgOrders().empty() ||
      (call.WindowFunction()->GetName() != "row_number" &&
       call.WindowFunction()->GetName() != "rank") ||
      orders[0].type != duckdb::OrderType::ASCENDING ||
      orders[0].null_order != duckdb::OrderByNullType::NULLS_LAST) {
    return std::nullopt;
  }
  const auto count = MostRows(filter, window.window_index);
  if (!count) {
    return std::nullopt;
  }
  NearestRows wanted{
    .distance = rows.Read(*orders[0].expression),
    .count = *count,
    .wants_all_ties =
      orders.size() > 1 || call.WindowFunction()->GetName() == "rank",
  };
  for (const auto& partition : call.Partitions()) {
    wanted.groups.push_back(rows.Read(*partition));
  }
  return wanted;
}

class NearestPlanner {
 public:
  NearestPlanner(duckdb::ClientContext& context,
                 std::unique_ptr<LogicalOperator>& join, NearestRows wanted)
    : _context{context}, _join{join}, _wanted{std::move(wanted)} {
    duckdb::LogicalJoin::GetTableReferences(*join->children[0], _left);
    duckdb::LogicalJoin::GetTableReferences(*join->children[1], _right);
  }

  void Plan() {
    const auto wanted = ShapeCondition::OfDistance(*_wanted.distance);
    const auto asking = SideThatAsks();
    if (!wanted || !wanted->rule.IsAboutShapes() || !asking || !IsWorthIt()) {
      return;
    }
    const auto& first = wanted->First();
    const auto& second = wanted->Second();
    const auto& mine = SideOf(first) == *asking ? first : second;
    const auto& other = &mine == &first ? second : first;
    if (SideOf(mine) != *asking || SideOf(other) != Opposite(*asking)) {
      return;
    }
    duckdb::SpatialJoinConditions conditions;
    auto& rule = conditions.rule;
    conditions.left.shape = mine.Copy();
    conditions.right.shape = other.Copy();
    if (wanted->IsOnGlobe()) {
      const auto use_spheroid = wanted->UseSpheroid();
      if (!use_spheroid) {
        return;
      }
      rule.globe = wanted->OwnGlobe();
      rule.use_spheroid = *use_spheroid;
    }
    rule.nearest = _wanted.count;
    rule.wants_all_ties = _wanted.wants_all_ties;
    rule.distance = std::numeric_limits<double>::infinity();
    rule.decides = false;
    conditions.text =
      absl::StrCat("nearest ", _wanted.count, " by ",
                   _wanted.distance->GetName().GetIdentifierName());
    Replace(*asking, std::move(conditions));
  }

 private:
  JoinSide SideOf(const Expression& expression) const {
    return JoinSide::GetCurrentJoinSide(expression, _left, _right);
  }

  static JoinSide Opposite(JoinSide side) noexcept {
    return side == JoinSide::LEFT ? JoinSide::RIGHT : JoinSide::LEFT;
  }

  LogicalOperator& Child(JoinSide side) const {
    return *_join->children[side == JoinSide::LEFT ? 0 : 1];
  }

  duckdb::idx_t RowsOf(JoinSide side) const {
    return Child(side).EstimateCardinality(_context);
  }

  std::optional<JoinSide> SideThatAsks() const {
    std::optional<JoinSide> asking;
    for (const auto& group : _wanted.groups) {
      const auto side = SideOf(*group);
      if (side == JoinSide::NONE) {
        continue;
      }
      if (side == JoinSide::BOTH || (asking && *asking != side)) {
        return std::nullopt;
      }
      asking = side;
    }
    if (!asking) {
      return RowsOf(JoinSide::LEFT) < RowsOf(JoinSide::RIGHT) ? JoinSide::RIGHT
                                                              : JoinSide::LEFT;
    }
    return asking;
  }

  bool IsWorthIt() const {
    return _join->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
           !IsBetterByKeys(_context,
                           downCast<duckdb::LogicalComparisonJoin>(*_join));
  }

  void Limit(const Expression& condition,
             duckdb::SpatialJoinConditions& conditions) const {
    const auto asked = ShapeCondition::Of(condition);
    if (!asked || !asked->farthest || !asked->is_near_when_true ||
        asked->rule.IsAboutBoxes() || asked->rule.extent == Extent::Centroid ||
        conditions.rule.globe) {
      return;
    }
    const auto* const distance =
      duckdb::BoundConstantExpression::TryGetNotNull(*asked->farthest);
    const auto& first = asked->First();
    const auto& second = asked->Second();
    const auto& left = *conditions.left.shape;
    const auto& right = *conditions.right.shape;
    if (distance && ((first.Equals(left) && second.Equals(right)) ||
                     (first.Equals(right) && second.Equals(left)))) {
      conditions.rule.distance = std::min(
        conditions.rule.distance, std::max(0., distance->GetValue<double>()));
    }
  }

  void Replace(JoinSide asking, duckdb::SpatialJoinConditions conditions) {
    auto spatial = std::make_unique<duckdb::LogicalSpatialJoin>(
      JoinType::INNER, duckdb::SpatialJoinConditions{});
    if (_join->type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
      auto& join = downCast<duckdb::LogicalJoin>(*_join);
      for (auto& condition : TakeConditions(join)) {
        Limit(*condition, conditions);
        AddCondition(conditions, std::move(condition), /*is_decided=*/false);
      }
      duckdb::LogicalJoin::MoveJoinState(join, *spatial);
    }
    conditions.counted = std::move(_wanted.counted);
    const auto rows = RowsOf(asking);
    spatial->conditions = std::move(conditions);
    spatial->children = std::move(_join->children);
    if (asking == JoinSide::RIGHT) {
      SwapSides(*spatial);
    }
    spatial->SetEstimatedCardinality(rows * _wanted.count);
    spatial->ResolveOperatorTypes();
    _join = std::move(spatial);
  }

  duckdb::ClientContext& _context;
  std::unique_ptr<LogicalOperator>& _join;
  NearestRows _wanted;
  irs::containers::FlatHashSet<duckdb::TableIndex> _left;
  irs::containers::FlatHashSet<duckdb::TableIndex> _right;
};

}  // namespace

void PlanNearestJoin(duckdb::ClientContext& context, LogicalOperator& plan) {
  auto* above = &plan;
  const duckdb::LogicalWindow* window = nullptr;
  if (plan.type == LogicalOperatorType::LOGICAL_FILTER &&
      plan.children[0]->type == LogicalOperatorType::LOGICAL_WINDOW) {
    above = plan.children[0].get();
    window = &downCast<duckdb::LogicalWindow>(*above);
  } else if (plan.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return;
  }
  const RowsBelow rows{above->children[0]};
  if (!rows.ArePairs()) {
    return;
  }
  auto wanted =
    window ? WantedBy(downCast<duckdb::LogicalFilter>(plan), *window, rows)
           : WantedBy(downCast<duckdb::LogicalAggregate>(plan), rows);
  if (wanted) {
    NearestPlanner{context, rows.Join(), std::move(*wanted)}.Plan();
  }
}

}  // namespace sdb::optimizer
