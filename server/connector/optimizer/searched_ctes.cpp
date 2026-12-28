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

#include "connector/optimizer/searched_ctes.hpp"

#include <iresearch/planner/column_binding_map.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/operator/logical_aggregate.hpp>
#include <iresearch/planner/operator/logical_cteref.hpp>
#include <iresearch/planner/operator/logical_materialized_cte.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/down_cast.hpp>

namespace sdb::optimizer {
namespace {

class SearchedCtes {
 public:
  explicit SearchedCtes(duckdb::LogicalOperator& plan) { AddSources(plan); }

  void Mark(duckdb::ColumnBinding column) {
    const auto source = _sources.find(column.table_index.index);
    if (source == _sources.end() || !_visited.insert(column).second) {
      return;
    }
    auto& op = *source->second;
    const auto position = column.column_index.GetIndex();
    switch (op.type) {
      case duckdb::LogicalOperatorType::LOGICAL_PROJECTION:
        MarkColumnsOf(*op.expressions[position]);
        return;
      case duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
        if (auto& aggregate =
              irs::utils::downCast<duckdb::LogicalAggregate>(op);
            aggregate.group_index == column.table_index) {
          MarkColumnsOf(*aggregate.groups[position]);
        }
        return;
      case duckdb::LogicalOperatorType::LOGICAL_UNION:
      case duckdb::LogicalOperatorType::LOGICAL_EXCEPT:
      case duckdb::LogicalOperatorType::LOGICAL_INTERSECT:
        for (auto& child : op.children) {
          Mark(child->GetColumnBindings()[position]);
        }
        return;
      case duckdb::LogicalOperatorType::LOGICAL_CTE_REF: {
        auto& ref = irs::utils::downCast<duckdb::LogicalCTERef>(op);
        auto& cte = *_sources.find(ref.cte_index.index)->second;
        if (cte.type == duckdb::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
          ref.is_searched = true;
          Mark(cte.children[0]->GetColumnBindings()[position]);
        }
        return;
      }
      default:
        return;
    }
  }

 private:
  void AddSources(duckdb::LogicalOperator& op) {
    for (const auto index : op.GetTableIndex()) {
      _sources.try_emplace(index.index, &op);
    }
    for (auto& child : op.children) {
      AddSources(*child);
    }
  }

  void MarkColumnsOf(const duckdb::Expression& expr) {
    duckdb::ExpressionIterator::VisitExpression<
      duckdb::BoundColumnRefExpression>(
      expr, [&](const duckdb::BoundColumnRefExpression& ref) {
        Mark(ref.Binding());
      });
  }

  irs::containers::FlatHashMap<duckdb::idx_t, duckdb::LogicalOperator*>
    _sources;
  duckdb::column_binding_set_t _visited;
};

}  // namespace

void MarkSearchedCtes(duckdb::LogicalOperator& plan,
                      std::span<const duckdb::ColumnBinding> searched_columns) {
  SearchedCtes ctes{plan};
  for (const auto column : searched_columns) {
    ctes.Mark(column);
  }
}

}  // namespace sdb::optimizer
