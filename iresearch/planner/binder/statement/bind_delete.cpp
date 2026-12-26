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

#include <memory>
#include <utility>
#include <vector>

#include "connector/relation_plan.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/where_binder.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/down_cast.hpp"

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
  const auto index = remove->table_index;
  auto& returned = remove->returned;
  auto result = BindReturning(std::move(node.returning_list),
                              WrittenRows(node, target, index, returned));
  ReturnVirtual(node, target, index, returned, result);
  if (returned.empty()) {
    for (const auto column : sdb::connector::RowIdOf(target.relation)) {
      returned.emplace_back(column);
    }
  }
  for (const auto& column : returned) {
    if (!column.IsVirtualColumn()) {
      remove->expressions.push_back(ReadColumn(get, column.GetPrimaryIndex()));
    }
  }
  remove->AddChild(std::move(root));
  result.plan->AddChild(std::move(remove));
  return result;
}

}  // namespace duckdb
