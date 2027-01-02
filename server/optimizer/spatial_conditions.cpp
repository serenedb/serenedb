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

#include <utility>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/filter.hpp"

namespace sdb::optimizer {
namespace {

using duckdb::BoundCastExpression;
using duckdb::BoundComparisonExpression;
using duckdb::Expression;
using duckdb::ExpressionClass;
using duckdb::ExpressionType;
using duckdb::LogicalOperatorType;
using irs::utils::downCast;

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
