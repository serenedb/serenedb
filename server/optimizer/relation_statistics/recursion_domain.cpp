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

#include "server/optimizer/relation_statistics/recursion_domain.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <functional>

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/relation_statistics/helper.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/expression_get.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/recursive_cte.hpp"

namespace duckdb {
namespace {

struct ColumnSources {
  void AddValues(idx_t count) {
    table_values = std::max(table_values, static_cast<double>(count));
  }

  double table_values = 0;
  std::vector<idx_t> own_columns;
};

class StepSources {
 public:
  StepSources(ClientContext& context, LogicalRecursiveCTE& cte,
              absl::FunctionRef<RelationStats(TableIndex)> get_cte_stats)
    : _context{context}, _cte{cte}, _get_cte_stats{get_cte_stats} {
    CollectDefinitions(*cte.children[1]);
  }

  std::optional<ColumnSources> Find(idx_t column) {
    ColumnSources sources;
    if (!AddColumn(*_cte.children[1], column, sources)) {
      return std::nullopt;
    }
    return sources;
  }

 private:
  void CollectDefinitions(LogicalOperator& op) {
    if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
      _definitions.emplace(downCast<LogicalMaterializedCTE>(op).table_index,
                           *op.children[0]);
    }
    for (auto& child : op.children) {
      CollectDefinitions(*child);
    }
  }

  bool AddColumn(LogicalOperator& op, idx_t column, ColumnSources& sources) {
    const auto bindings = op.GetColumnBindings();
    return column < bindings.size() && Add(op, bindings[column], sources);
  }

  bool Add(LogicalOperator& op, ColumnBinding binding, ColumnSources& sources) {
    if (!absl::c_linear_search(op.GetTableIndex(), binding.table_index)) {
      return absl::c_any_of(op.children, [&](auto& child) {
        return Add(*child, binding, sources);
      });
    }
    const auto column = binding.column_index.GetIndex();
    switch (op.type) {
      case LogicalOperatorType::LOGICAL_PROJECTION:
        return Add(*op.children[0],
                   *downCast<LogicalProjection>(op).expressions[column],
                   sources);
      case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
        auto& aggregate = downCast<LogicalAggregate>(op);
        return binding.table_index == aggregate.group_index &&
               Add(*op.children[0], *aggregate.groups[column], sources);
      }
      case LogicalOperatorType::LOGICAL_UNION:
        return absl::c_all_of(op.children, [&](auto& child) {
          return AddColumn(*child, column, sources);
        });
      case LogicalOperatorType::LOGICAL_EXCEPT:
      case LogicalOperatorType::LOGICAL_INTERSECT:
        return AddColumn(*op.children[0], column, sources);
      case LogicalOperatorType::LOGICAL_CTE_REF:
        return AddReference(downCast<LogicalCTERef>(op), column, sources);
      case LogicalOperatorType::LOGICAL_GET:
        if (!op.children.empty()) {
          return false;
        }
        return AddValues(RelationStatisticsHelper::ExtractGetStats(
                           downCast<LogicalGet>(op), _context),
                         binding, sources);
      case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
        sources.AddValues(
          downCast<LogicalExpressionGet>(op).expressions.size());
        return true;
      default:
        return false;
    }
  }

  bool Add(LogicalOperator& input, const Expression& expression,
           ColumnSources& sources) {
    if (BoundCastExpression::IsCast(expression)) {
      return Add(input,
                 BoundCastExpression::Child(
                   downCast<BoundFunctionExpression>(expression)),
                 sources);
    }
    switch (expression.GetExpressionClass()) {
      case ExpressionClass::BOUND_COLUMN_REF:
        return Add(input,
                   downCast<BoundColumnRefExpression>(expression).Binding(),
                   sources);
      case ExpressionClass::BOUND_CONSTANT:
        sources.AddValues(1);
        return true;
      case ExpressionClass::BOUND_CASE: {
        auto& choice = downCast<BoundCaseExpression>(expression);
        return Add(input, choice.Else(), sources) &&
               absl::c_all_of(choice.CaseChecks(), [&](auto& check) {
                 return Add(input, *check.then_expr, sources);
               });
      }
      case ExpressionClass::BOUND_OPERATOR:
        return expression.GetExpressionType() ==
                 ExpressionType::OPERATOR_COALESCE &&
               absl::c_all_of(
                 downCast<BoundOperatorExpression>(expression).GetChildren(),
                 [&](auto& child) { return Add(input, *child, sources); });
      default:
        return false;
    }
  }

  bool AddReference(LogicalCTERef& ref, idx_t column, ColumnSources& sources) {
    if (ref.cte_index == _cte.table_index) {
      if (!absl::c_linear_search(sources.own_columns, column)) {
        sources.own_columns.push_back(column);
      }
      return true;
    }
    if (auto definition = _definitions.find(ref.cte_index);
        definition != _definitions.end()) {
      return AddColumn(definition->second, column, sources);
    }
    const auto stats = _get_cte_stats(ref.cte_index);
    return column < stats.columns.size() &&
           AddValues(stats, stats.columns[column].binding, sources);
  }

  static bool AddValues(const RelationStats& stats, ColumnBinding binding,
                        ColumnSources& sources) {
    const auto column = stats.GetColumnStats(binding);
    if (!stats.stats_initialized || !column) {
      return false;
    }
    sources.AddValues(column->distinct_count.distinct_count);
    return true;
  }

  ClientContext& _context;
  LogicalRecursiveCTE& _cte;
  absl::FunctionRef<RelationStats(TableIndex)> _get_cte_stats;
  irs::containers::NodeHashMap<TableIndex,
                               std::reference_wrapper<LogicalOperator>>
    _definitions;
};

std::optional<double> CountValues(
  const std::vector<std::optional<ColumnSources>>& steps,
  const RelationStats& anchor, idx_t column) {
  std::vector<idx_t> reached{column};
  double values = 1;
  for (idx_t i = 0; i < reached.size(); ++i) {
    auto& step = steps[reached[i]];
    if (!step) {
      return std::nullopt;
    }
    const auto& first = anchor.columns[reached[i]].distinct_count;
    values = std::max({values, step->table_values,
                       static_cast<double>(
                         std::min(first.distinct_count, anchor.cardinality))});
    for (const auto own : step->own_columns) {
      if (!absl::c_linear_search(reached, own)) {
        reached.push_back(own);
      }
    }
  }
  return values;
}

}  // namespace

RecursionDomain GetRecursionDomain(
  ClientContext& context, LogicalRecursiveCTE& cte, const RelationStats& anchor,
  absl::FunctionRef<RelationStats(TableIndex)> get_cte_stats) {
  RecursionDomain domain;
  domain.column_values.resize(cte.column_count);
  if (!anchor.stats_initialized || anchor.columns.size() != cte.column_count) {
    return domain;
  }
  StepSources step_sources{context, cte, get_cte_stats};
  std::vector<std::optional<ColumnSources>> steps;
  for (idx_t column = 0; column < cte.column_count; ++column) {
    steps.push_back(step_sources.Find(column));
  }
  for (idx_t column = 0; column < cte.column_count; ++column) {
    domain.column_values[column] = CountValues(steps, anchor, column);
  }

  std::vector<idx_t> keys;
  for (auto& target : cte.key_targets) {
    keys.push_back(downCast<BoundColumnRefExpression>(*target)
                     .Binding()
                     .column_index.GetIndex());
  }
  if (keys.empty() && !cte.union_all) {
    keys.resize(cte.column_count);
    absl::c_iota(keys, 0);
  }
  const bool is_bounded = !keys.empty() && absl::c_all_of(keys, [&](idx_t key) {
    return domain.column_values[key].has_value();
  });
  if (is_bounded) {
    domain.rows = absl::c_accumulate(keys, 1.0, [&](double rows, idx_t key) {
      return rows * *domain.column_values[key];
    });
  }
  return domain;
}

}  // namespace duckdb
