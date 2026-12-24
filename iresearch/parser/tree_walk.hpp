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

#pragma once

#include <absl/algorithm/container.h>

#include <concepts>
#include <memory>
#include <type_traits>
#include <vector>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/expression/list.hpp"
#include "iresearch/parser/parsed_data/copy_info.hpp"
#include "iresearch/parser/query_node/list.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/tableref/list.hpp"

namespace duckdb {
namespace tree_walk {

template<typename Node, typename T, typename Each>
void Give(std::unique_ptr<T>& child, Each&& each) {
  if (!child) {
    return;
  }
  if constexpr (std::is_const_v<Node>) {
    each(std::as_const(*child));
  } else {
    each(child);
  }
}

template<typename Node, typename T, typename Each>
void Give(const std::unique_ptr<T>& child, Each&& each) {
  if (child) {
    each(std::as_const(*child));
  }
}

template<typename Node, typename Children, typename Each>
void GiveAll(Children& children, Each&& each) {
  for (auto& child : children) {
    Give<Node>(child, each);
  }
}

template<typename Node, typename Each>
void GiveQuery(auto& statement, Each&& each) {
  if (statement) {
    Give<Node>(statement->node, each);
  }
}

template<typename Node, typename Each>
void GiveOrders(auto& orders, Each&& each) {
  for (auto& order : orders) {
    Give<Node>(order.expression, each);
  }
}

template<typename Node, typename Each>
void GiveSet(auto& set, Each&& each) {
  if (set) {
    GiveAll<Node>(set->expressions, each);
    Give<Node>(set->condition, each);
  }
}

template<typename Node, typename Each>
void GiveReplaced(Node& star, Each&& each) {
  auto& replaced = [&] -> auto& {
    if constexpr (std::is_const_v<Node>) {
      return star.ReplaceList();
    } else {
      return star.ReplaceListMutable();
    }
  }();
  std::vector<decltype(&*replaced.begin())> entries;
  entries.reserve(replaced.size());
  for (auto& entry : replaced) {
    entries.push_back(&entry);
  }
  absl::c_sort(entries,
               [](auto* a, auto* b) { return a->first < b->first; });
  for (auto* entry : entries) {
    Give<Node>(entry->second, each);
  }
}

}  // namespace tree_walk

template<typename Node, typename Each>
  requires std::same_as<std::remove_const_t<Node>, ParsedExpression>
void ForEachChild(Node& node, Each&& each) {
  StackDepth::Check();
  switch (node.GetExpressionClass()) {
    case ExpressionClass::STAR: {
      auto& star = node.template Cast<StarExpression>();
      tree_walk::GiveReplaced(star, each);
      if constexpr (std::is_const_v<Node>) {
        tree_walk::Give<Node>(star.Expression(), each);
      } else {
        tree_walk::Give<Node>(star.ExpressionMutable(), each);
      }
      return;
    }
    case ExpressionClass::SUBQUERY: {
      auto& subquery = node.template Cast<SubqueryExpression>();
      if constexpr (std::is_const_v<Node>) {
        tree_walk::Give<Node>(subquery.GetChild(), each);
        tree_walk::GiveQuery<Node>(subquery.Subquery(), each);
      } else {
        tree_walk::Give<Node>(subquery.GetChildMutable(), each);
        tree_walk::GiveQuery<Node>(subquery.SubqueryMutable(), each);
      }
      return;
    }
    default:
      break;
  }
  if constexpr (std::is_const_v<Node>) {
    for (const auto& child : node.Children()) {
      each(child);
    }
  } else {
    for (auto& child : node.ChildrenMutable()) {
      if (child) {
        each(child);
      }
    }
  }
  if (node.GetExpressionClass() == ExpressionClass::CAST) {
    tree_walk::Give<Node>(node.template Cast<CastExpression>().GetTargetType(),
                          each);
  }
}

template<typename Node, typename Each>
  requires std::same_as<std::remove_const_t<Node>, TableRef>
void ForEachChild(Node& node, Each&& each) {
  using tree_walk::Give;
  using tree_walk::GiveAll;
  using tree_walk::GiveOrders;
  using tree_walk::GiveQuery;
  StackDepth::Check();
  switch (node.type) {
    case TableReferenceType::BASE_TABLE: {
      auto& base = node.template Cast<BaseTableRef>();
      if (base.at_clause) {
        Give<Node>(base.at_clause->ExpressionMutable(), each);
      }
      return;
    }
    case TableReferenceType::SUBQUERY:
      GiveQuery<Node>(node.template Cast<SubqueryRef>().subquery, each);
      return;
    case TableReferenceType::JOIN: {
      auto& join = node.template Cast<JoinRef>();
      Give<Node>(join.left, each);
      Give<Node>(join.right, each);
      Give<Node>(join.condition, each);
      GiveAll<Node>(join.duplicate_eliminated_columns, each);
      Give<Node>(join.ranking_expression, each);
      return;
    }
    case TableReferenceType::TABLE_FUNCTION: {
      auto& function = node.template Cast<TableFunctionRef>();
      Give<Node>(function.function, each);
      GiveQuery<Node>(function.subquery, each);
      return;
    }
    case TableReferenceType::EXPRESSION_LIST:
      for (auto& row : node.template Cast<ExpressionListRef>().values) {
        GiveAll<Node>(row, each);
      }
      return;
    case TableReferenceType::PIVOT: {
      auto& pivot = node.template Cast<PivotRef>();
      Give<Node>(pivot.source, each);
      GiveAll<Node>(pivot.aggregates, each);
      for (auto& column : pivot.pivots) {
        GiveAll<Node>(column.pivot_expressions, each);
        for (auto& entry : column.entries) {
          Give<Node>(entry.expr, each);
        }
        Give<Node>(column.subquery, each);
      }
      return;
    }
    case TableReferenceType::SHOW_REF:
      Give<Node>(node.template Cast<ShowRef>().query, each);
      return;
    case TableReferenceType::MATCH_RECOGNIZE: {
      auto& match = node.template Cast<MatchRecognizeRef>();
      Give<Node>(match.input, each);
      auto& config = *match.config;
      GiveAll<Node>(config.partition_expressions, each);
      GiveOrders<Node>(config.order_by_expressions, each);
      GiveAll<Node>(config.measures_expression_list, each);
      GiveAll<Node>(config.defines_expression_list, each);
      Give<Node>(config.pattern, each);
      return;
    }
    case TableReferenceType::INVALID:
    case TableReferenceType::CTE:
    case TableReferenceType::EMPTY_FROM:
    case TableReferenceType::COLUMN_DATA:
    case TableReferenceType::BOUND_TABLE_REF:
    case TableReferenceType::FILE:
      return;
  }
}

template<typename Node, typename Each>
  requires std::same_as<std::remove_const_t<Node>, QueryNode>
void ForEachChild(Node& node, Each&& each) {
  using tree_walk::Give;
  using tree_walk::GiveAll;
  using tree_walk::GiveOrders;
  using tree_walk::GiveQuery;
  using tree_walk::GiveSet;
  StackDepth::Check();
  for (auto& [name, cte] : node.cte_map.map) {
    Give<Node>(cte->query_node, each);
    GiveAll<Node>(cte->key_targets, each);
    GiveAll<Node>(cte->payload_aggregates, each);
  }
  switch (node.type) {
    case QueryNodeType::SELECT_NODE: {
      auto& select = node.template Cast<SelectNode>();
      Give<Node>(select.from_table, each);
      GiveAll<Node>(select.select_list, each);
      Give<Node>(select.where_clause, each);
      GiveAll<Node>(select.groups.group_expressions, each);
      Give<Node>(select.having, each);
      Give<Node>(select.qualify, each);
      break;
    }
    case QueryNodeType::SET_OPERATION_NODE:
      GiveAll<Node>(node.template Cast<SetOperationNode>().children, each);
      break;
    case QueryNodeType::RECURSIVE_CTE_NODE: {
      auto& recursive = node.template Cast<RecursiveCTENode>();
      Give<Node>(recursive.left, each);
      Give<Node>(recursive.right, each);
      GiveAll<Node>(recursive.key_targets, each);
      break;
    }
    case QueryNodeType::INSERT_QUERY_NODE: {
      auto& insert = node.template Cast<InsertQueryNode>();
      Give<Node>(insert.table_ref, each);
      GiveQuery<Node>(insert.select_statement, each);
      if (insert.on_conflict_info) {
        GiveSet<Node>(insert.on_conflict_info->set_info, each);
        Give<Node>(insert.on_conflict_info->condition, each);
      }
      GiveAll<Node>(insert.returning_list, each);
      break;
    }
    case QueryNodeType::UPDATE_QUERY_NODE: {
      auto& update = node.template Cast<UpdateQueryNode>();
      Give<Node>(update.table, each);
      Give<Node>(update.from_table, each);
      GiveSet<Node>(update.set_info, each);
      GiveAll<Node>(update.returning_list, each);
      break;
    }
    case QueryNodeType::DELETE_QUERY_NODE: {
      auto& erase = node.template Cast<DeleteQueryNode>();
      Give<Node>(erase.table, each);
      GiveAll<Node>(erase.truncate_group, each);
      GiveAll<Node>(erase.using_clauses, each);
      Give<Node>(erase.condition, each);
      GiveAll<Node>(erase.returning_list, each);
      break;
    }
    case QueryNodeType::MERGE_QUERY_NODE: {
      auto& merge = node.template Cast<MergeQueryNode>();
      Give<Node>(merge.target, each);
      Give<Node>(merge.source, each);
      Give<Node>(merge.join_condition, each);
      for (auto& [condition, actions] : merge.actions) {
        for (auto& action : actions) {
          Give<Node>(action->condition, each);
          GiveSet<Node>(action->update_info, each);
          GiveAll<Node>(action->expressions, each);
        }
      }
      GiveAll<Node>(merge.returning_list, each);
      break;
    }
    case QueryNodeType::COPY_QUERY_NODE:
      Give<Node>(node.template Cast<CopyQueryNode>().info->select_statement,
                 each);
      break;
    case QueryNodeType::BOUND_SUBQUERY_NODE:
      break;
  }
  for (auto& modifier : node.modifiers) {
    switch (modifier->type) {
      case ResultModifierType::LIMIT_MODIFIER: {
        auto& limit = modifier->template Cast<LimitModifier>();
        Give<Node>(limit.limit, each);
        Give<Node>(limit.offset, each);
        break;
      }
      case ResultModifierType::ORDER_MODIFIER:
        GiveOrders<Node>(modifier->template Cast<OrderModifier>().orders,
                         each);
        break;
      case ResultModifierType::DISTINCT_MODIFIER:
        GiveAll<Node>(
          modifier->template Cast<DistinctModifier>().distinct_on_targets,
          each);
        break;
      default:
        break;
    }
  }
}

}  // namespace duckdb
