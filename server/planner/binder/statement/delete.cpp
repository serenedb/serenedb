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

#include "server/parser/query_node/delete.hpp"

#include <absl/algorithm/container.h>

#include <iterator>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/statement/delete.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression_binder/where.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/delete.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

BoundStatement Binder::Bind(DeleteStatement& statement) {
  return Bind(*statement.node);
}

BoundStatement Binder::BindNode(DeleteQueryNode& node) {
  auto scan = BindTarget(*node.table, TableRefUse::DML_TARGET,
                         sdb::catalog::AclMode::Delete);
  const auto target = TargetOf(scan, *node.table, "delete from");
  if (auto expanded = TryExpandTriggers(node, target)) {
    return std::move(*expanded);
  }
  const auto& get = downCast<LogicalGet>(*scan.plan);
  auto root = std::move(scan.plan);
  std::unique_ptr<LogicalOperator> others;
  for (auto& clause : node.using_clauses) {
    const auto binder = CreateBinder(context, this);
    auto other = binder->Bind(*clause);
    others = others ? LogicalCrossProduct::Create(std::move(others),
                                                  std::move(other.plan))
                    : std::move(other.plan);
    MoveCorrelatedExpressions(*binder);
    bind_context.AddContext(std::move(binder->bind_context));
  }
  if (others) {
    root = LogicalCrossProduct::Create(std::move(root), std::move(others));
  }
  if (node.condition) {
    WhereBinder binder{*this, context};
    auto condition = binder.Bind(node.condition);
    PlanSubqueries(condition, root);
    auto filter = std::make_unique<LogicalFilter>(std::move(condition));
    filter->AddChild(std::move(root));
    root = std::move(filter);
  }

  auto remove = std::make_unique<LogicalDelete>(target.relation, GetRunScope(),
                                                GenerateTableIndex());
  remove->row_id_handling = node.using_clauses.empty()
                              ? RowIdHandling::ASSUME_UNIQUE
                              : RowIdHandling::KEEP_FIRST;
  BindRowId(get, remove->expressions);
  if (node.returning_list.empty()) {
    remove->AddChild(std::move(root));
    return CountOf(std::move(remove));
  }
  remove->return_chunk = true;
  remove->return_columns = BindOldRow(target, get, remove->expressions);
  remove->AddChild(std::move(root));
  const auto index = remove->table_index;
  auto returned = target.RowColumns();
  const bool for_triggers = global_binder_state->trigger_bases.contains(&node);
  auto result = BindReturning(
    {std::move(node.returning_names), std::move(node.returning_list)},
    {
      .node = node,
      .target = target,
      .index = index,
      .columns = returned,
      .scan = for_triggers ? nullptr : &get,
      .joined = !for_triggers,
    });
  ReturnVirtual(node, target, index, returned, result);
  for (auto i = target.rows.size(); i < returned.size(); ++i) {
    remove->returning_virtual_columns.push_back(returned[i].GetPrimaryIndex());
  }
  absl::c_move(PassColumns(*remove, result),
               std::back_inserter(remove->expressions));
  result.plan->AddChild(std::move(remove));
  return result;
}

}  // namespace duckdb
