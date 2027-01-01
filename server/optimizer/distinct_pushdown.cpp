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

#include "server/optimizer/distinct_pushdown.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <limits>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/optimizer/search/plan_index.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/set_operation.hpp"
#include "server/planner/operator/top_n.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {
namespace {

constexpr idx_t NO_LIMIT = std::numeric_limits<int64_t>::max();

bool CanFail(const Expression& expression) {
  const auto compressed = CMUtils::GetWrappedInput(expression);
  return compressed ? CanFail(*compressed) : expression.CanThrow();
}

struct RowNeeds {
  void Add(const Expression& expression) {
    if (repeats) {
      return;
    }
    const bool fails = CanFail(expression);
    can_fail |= fails;
    repeats |= expression.IsVolatile() || (may_lose_rows && fails);
  }

  void Merge(const RowNeeds& other) {
    repeats |= other.repeats;
    may_lose_rows |= other.may_lose_rows;
    can_fail |= other.can_fail;
    reads_entries |= other.reads_entries;
    ends_at_limit &= other.ends_at_limit;
    limit = std::max(limit, other.limit);
  }

  bool repeats = true;
  bool may_lose_rows = false;
  bool can_fail = false;
  bool reads_entries = false;
  bool ends_at_limit = false;
  idx_t limit = NO_LIMIT;
};

RowNeeds NeedsOf(const LogicalAggregate& aggregate, const optional_idx limit,
                 const bool ends_at_limit) {
  const bool limits_groups = limit.IsValid() && aggregate.GroupsOnce() &&
                             GroupedAggregateData::CanLimitGroups(
                               aggregate.groups, aggregate.expressions);
  return {
    .repeats = !aggregate.IgnoresDuplicates(),
    .may_lose_rows = limits_groups,
    .reads_entries = absl::c_any_of(
      aggregate.expressions,
      [](const auto& expression) {
        const auto& value = downCast<BoundAggregateExpression>(*expression);
        return !value.IsDistinct() && !value.Function().GathersRows();
      }),
    .ends_at_limit =
      ends_at_limit && limits_groups && aggregate.expressions.empty(),
    .limit = limits_groups ? std::clamp<idx_t>(limit.GetIndex(), 1, NO_LIMIT)
                           : NO_LIMIT,
  };
}

void PushHint(LogicalGet& get, RowNeeds needs) {
  auto* const scan = sdb::optimizer::SearchBindOf(get);
  if (!scan || needs.repeats) {
    return;
  }
  bool drops_rows = get.dynamic_filters != nullptr;
  for (const auto& entry : get.table_filters) {
    const auto& filter =
      *ExpressionFilter::GetExpressionFilter(entry.Filter(), "DistinctPushdown")
         .expr;
    drops_rows |= ExpressionFilter::ContainsInternalFunction(
      filter, DynamicFilterScalarFun::NAME);
    needs.Add(filter);
  }
  if (!needs.repeats && !(drops_rows && needs.can_fail)) {
    scan->distinct_hint = {
      .limit = needs.limit,
      .ends_at_limit = needs.ends_at_limit,
      .reads_entries = needs.reads_entries,
    };
  }
}

class HintWalk {
 public:
  void Visit(LogicalOperator& op, RowNeeds needs, optional_idx limit = {}) {
    StackDepth::Check();
    RowNeeds subquery;
    auto join_type = JoinType::INNER;
    switch (op.type) {
      case LogicalOperatorType::LOGICAL_GET:
        PushHint(downCast<LogicalGet>(op), needs);
        needs = {};
        break;
      case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
        needs =
          NeedsOf(downCast<LogicalAggregate>(op), limit, needs.ends_at_limit);
        break;
      case LogicalOperatorType::LOGICAL_LIMIT:
        Visit(*op.children[0], {.ends_at_limit = true},
              downCast<LogicalLimit>(op).TotalRows());
        return;
      case LogicalOperatorType::LOGICAL_TOP_N: {
        const auto& top_n = downCast<LogicalTopN>(op);
        Visit(*op.children[0], {}, top_n.limit + top_n.offset);
        return;
      }
      case LogicalOperatorType::LOGICAL_PROJECTION:
      case LogicalOperatorType::LOGICAL_FILTER:
      case LogicalOperatorType::LOGICAL_UNION:
        break;
      case LogicalOperatorType::LOGICAL_EXCEPT:
      case LogicalOperatorType::LOGICAL_INTERSECT:
        needs = {
          .repeats = downCast<LogicalSetOperation>(op).setop_all,
          .may_lose_rows = true,
        };
        break;
      case LogicalOperatorType::LOGICAL_ANY_JOIN:
      case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
        join_type = downCast<LogicalJoin>(op).join_type;
        needs.repeats |= join_type == JoinType::SINGLE;
        subquery = {
          .repeats = OutputsSide(join_type, 0) && OutputsSide(join_type, 1),
          .may_lose_rows = true,
        };
        [[fallthrough]];
      case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
        needs.may_lose_rows = true;
        break;
      case LogicalOperatorType::LOGICAL_CTE_REF: {
        const auto [reader, is_first] =
          ctes.try_emplace(downCast<LogicalCTERef>(op).cte_index, needs);
        if (!is_first) {
          reader->second.Merge(needs);
        }
        return;
      }
      case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
        Visit(*op.children[1], needs);
        Visit(*op.children[0],
              ctes[downCast<LogicalMaterializedCTE>(op).table_index]);
        return;
      default:
        needs = {};
    }
    LogicalOperatorVisitor::EnumerateExpressions(
      op, [&](const std::unique_ptr<Expression>* expression) {
        needs.Add(**expression);
        subquery.Add(**expression);
      });
    if (op.type != LogicalOperatorType::LOGICAL_PROJECTION) {
      limit = {};
    }
    for (idx_t i = 0; i < op.children.size(); i++) {
      Visit(*op.children[i], OutputsSide(join_type, i) ? needs : subquery,
            limit);
    }
  }

 private:
  irs::containers::FlatHashMap<TableIndex, RowNeeds> ctes;
};

}  // namespace

void DistinctPushdown::Optimize(LogicalOperator& plan) {
  HintWalk().Visit(plan, {});
}

}  // namespace duckdb
