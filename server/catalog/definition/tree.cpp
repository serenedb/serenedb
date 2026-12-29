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

#include "server/catalog/definition/tree.hpp"

#include <type_traits>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/info/copy.hpp"
#include "server/parser/query_node/copy.hpp"
#include "server/parser/query_node/delete.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/query_node/merge.hpp"
#include "server/parser/query_node/recursive_cte.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/query_node/set_operation.hpp"
#include "server/parser/query_node/update.hpp"
#include "server/parser/statement/insert.hpp"
#include "server/parser/statement/merge_into.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/statement/update.hpp"
#include "server/parser/tableref/at_clause.hpp"
#include "server/parser/tableref/list.hpp"
#include "server/parser/tableref/match_recognize.hpp"

namespace sdb::catalog {
namespace {

template<typename Visitor>
class Walk {
  static constexpr bool kReads = std::is_base_of_v<TreeReader, Visitor>;

  template<typename T>
  using Seen = std::conditional_t<kReads, const T, T>;
  template<typename T>
  using Owned = Seen<std::unique_ptr<T>>;

 public:
  explicit Walk(const Visitor& visitor) : _visitor{visitor} {}

  void Expression(Seen<duckdb::ParsedExpression>& node) {
    duckdb::StackDepth::Check();
    if constexpr (kReads) {
      for (const auto& child : node.Children()) {
        Expression(child);
      }
    } else {
      for (auto& child : node.ChildrenMutable()) {
        Expression(child);
      }
    }
    switch (node.GetExpressionClass()) {
      case duckdb::ExpressionClass::CAST:
        Expression(
          *irs::utils::downCast<duckdb::CastExpression>(node).GetTargetType());
        break;
      case duckdb::ExpressionClass::SUBQUERY: {
        auto& subquery = irs::utils::downCast<duckdb::SubqueryExpression>(node);
        if constexpr (kReads) {
          Query(subquery.Subquery());
        } else {
          Query(subquery.SubqueryMutable());
        }
        break;
      }
      default:
        break;
    }
    _visitor.expression(node);
  }

  void Relation(const duckdb::TableRef& node)
    requires(kReads)
  {
    duckdb::StackDepth::Check();
    Children(node);
    _visitor.relation(node);
  }

  void Query(Seen<duckdb::QueryNode>& node) {
    duckdb::StackDepth::Check();
    if constexpr (std::is_same_v<Visitor, ScopedTreeReader>) {
      _visitor.enter(node);
    }
    for (auto& entry : node.cte_map.map) {
      auto& cte = *entry.second;
      Query(cte.query_node);
      Expressions(cte.payload_aggregates);
    }
    Children(node);
    for (auto& modifier : node.modifiers) {
      Modifier(*modifier);
    }
    _visitor.query(node);
  }

 private:
  void Expression(Owned<duckdb::ParsedExpression>& node) {
    if (node) {
      Expression(*node);
      if constexpr (std::is_same_v<Visitor, ReplacingTreeVisitor>) {
        _visitor.replace(node);
      }
    }
  }

  void Expressions(
    Seen<std::vector<std::unique_ptr<duckdb::ParsedExpression>>>& nodes) {
    for (auto& node : nodes) {
      Expression(node);
    }
  }

  void Orders(Seen<std::vector<duckdb::OrderByNode>>& orders) {
    for (auto& order : orders) {
      Expression(order.expression);
    }
  }

  void Query(Owned<duckdb::QueryNode>& node) {
    if (node) {
      Query(*node);
    }
  }

  void Query(Owned<duckdb::SelectStatement>& statement) {
    if (statement) {
      Query(*statement->node);
    }
  }

  void Relations(Seen<std::vector<std::unique_ptr<duckdb::TableRef>>>& nodes) {
    for (auto& node : nodes) {
      Relation(node);
    }
  }

  void Elements(Seen<std::vector<duckdb::GraphElementPattern>>& elements) {
    for (auto& element : elements) {
      Expression(element.where_clause);
      Expression(element.cost);
      Elements(element.path);
    }
  }

  void Set(Owned<duckdb::UpdateSetInfo>& set) {
    if (set) {
      Expressions(set->expressions);
      Expression(set->condition);
    }
  }

  void Relation(Owned<duckdb::TableRef>& node) {
    if (!node) {
      return;
    }
    if constexpr (kReads) {
      Relation(*node);
    } else {
      duckdb::StackDepth::Check();
      if constexpr (std::is_same_v<Visitor, ReplacingTreeVisitor>) {
        _visitor.enter(node);
      }
      Children(*node);
      _visitor.relation(node);
    }
  }

  void Children(Seen<duckdb::TableRef>& node) {
    switch (node.type) {
      using enum duckdb::TableReferenceType;
      case BASE_TABLE:
        if (auto& at =
              irs::utils::downCast<duckdb::BaseTableRef>(node).at_clause) {
          Expression(at->GetExpression());
        }
        return;
      case JOIN: {
        auto& join = irs::utils::downCast<duckdb::JoinRef>(node);
        Relation(join.left);
        Relation(join.right);
        Expression(join.condition);
        Expression(join.ranking_expression);
        return;
      }
      case SUBQUERY:
        Query(irs::utils::downCast<duckdb::SubqueryRef>(node).subquery);
        return;
      case TABLE_FUNCTION:
        Expression(
          irs::utils::downCast<duckdb::TableFunctionRef>(node).function);
        return;
      case EXPRESSION_LIST:
        for (auto& row :
             irs::utils::downCast<duckdb::ExpressionListRef>(node).values) {
          Expressions(row);
        }
        return;
      case PIVOT: {
        auto& pivot = irs::utils::downCast<duckdb::PivotRef>(node);
        Relation(pivot.source);
        Expressions(pivot.aggregates);
        for (auto& column : pivot.pivots) {
          Expressions(column.pivot_expressions);
          for (auto& entry : column.entries) {
            Expression(entry.expr);
          }
          Query(column.subquery);
        }
        return;
      }
      case SHOW_REF:
        Query(irs::utils::downCast<duckdb::ShowRef>(node).query);
        return;
      case MATCH_RECOGNIZE: {
        auto& match = irs::utils::downCast<duckdb::MatchRecognizeRef>(node);
        Relation(match.input);
        Expressions(match.config->partition_expressions);
        Orders(match.config->order_by_expressions);
        Expressions(match.config->measures_expression_list);
        Expressions(match.config->defines_expression_list);
        Expression(match.config->pattern);
        return;
      }
      case GRAPH_TABLE: {
        auto& graph = irs::utils::downCast<duckdb::GraphTableRef>(node);
        Expressions(graph.functions);
        for (auto& path : graph.path_patterns) {
          Elements(path.elements);
        }
        Expression(graph.where_clause);
        Expressions(graph.columns);
        return;
      }
      case FILE:
      case EMPTY_FROM:
      case COLUMN_DATA:
      case INVALID:
      case CTE:
      case BOUND_TABLE_REF:
        return;
    }
    SDB_ASSERT(false);
  }

  void Children(Seen<duckdb::QueryNode>& node) {
    switch (node.type) {
      using enum duckdb::QueryNodeType;
      case SELECT_NODE: {
        auto& select = irs::utils::downCast<duckdb::SelectNode>(node);
        Relation(select.from_table);
        Expressions(select.select_list);
        Expression(select.where_clause);
        Expressions(select.groups.group_expressions);
        Expression(select.having);
        Expression(select.qualify);
        return;
      }
      case SET_OPERATION_NODE:
        for (auto& child :
             irs::utils::downCast<duckdb::SetOperationNode>(node).children) {
          Query(child);
        }
        return;
      case RECURSIVE_CTE_NODE: {
        auto& recursive = irs::utils::downCast<duckdb::RecursiveCTENode>(node);
        Query(recursive.left);
        Query(recursive.right);
        Expressions(recursive.key_targets);
        return;
      }
      case UPDATE_QUERY_NODE: {
        auto& update = irs::utils::downCast<duckdb::UpdateQueryNode>(node);
        Relation(update.table);
        Relation(update.from_table);
        Set(update.set_info);
        Expressions(update.returning_list);
        return;
      }
      case DELETE_QUERY_NODE: {
        auto& deletion = irs::utils::downCast<duckdb::DeleteQueryNode>(node);
        Relation(deletion.table);
        Relations(deletion.using_clauses);
        Expression(deletion.condition);
        Expressions(deletion.returning_list);
        return;
      }
      case INSERT_QUERY_NODE: {
        auto& insert = irs::utils::downCast<duckdb::InsertQueryNode>(node);
        Query(insert.select_statement);
        if (insert.on_conflict_info) {
          Expressions(insert.on_conflict_info->target);
          Expression(insert.on_conflict_info->condition);
          Set(insert.on_conflict_info->set_info);
        }
        Expressions(insert.returning_list);
        return;
      }
      case MERGE_QUERY_NODE: {
        auto& merge = irs::utils::downCast<duckdb::MergeQueryNode>(node);
        Relation(merge.target);
        Relation(merge.source);
        Expression(merge.join_condition);
        for (auto& [_, actions] : merge.actions) {
          for (auto& action : actions) {
            Expression(action->condition);
            Set(action->update_info);
            Expressions(action->expressions);
          }
        }
        Expressions(merge.returning_list);
        return;
      }
      case COPY_QUERY_NODE: {
        auto& copy = *irs::utils::downCast<duckdb::CopyQueryNode>(node).info;
        Query(copy.select_statement);
        Expression(copy.file_path_expression);
        Expression(copy.where_clause);
        for (auto& [_, option] : copy.parsed_options) {
          Expression(option);
        }
        return;
      }
      case BOUND_SUBQUERY_NODE:
        return;
    }
    SDB_ASSERT(false);
  }

  void Modifier(Seen<duckdb::ResultModifier>& modifier) {
    switch (modifier.type) {
      using enum duckdb::ResultModifierType;
      case LIMIT_MODIFIER: {
        auto& limit = irs::utils::downCast<duckdb::LimitModifier>(modifier);
        Expression(limit.limit);
        Expression(limit.offset);
        return;
      }
      case ORDER_MODIFIER:
        Orders(irs::utils::downCast<duckdb::OrderModifier>(modifier).orders);
        return;
      case DISTINCT_MODIFIER:
        Expressions(irs::utils::downCast<duckdb::DistinctModifier>(modifier)
                      .distinct_on_targets);
        return;
    }
    SDB_ASSERT(false);
  }

  const Visitor& _visitor;
};

}  // namespace

void VisitTree(duckdb::ParsedExpression& tree, const TreeVisitor& visitor) {
  Walk{visitor}.Expression(tree);
}

void VisitTree(duckdb::QueryNode& tree, const TreeVisitor& visitor) {
  Walk{visitor}.Query(tree);
}

void VisitTree(duckdb::ParsedExpression& tree,
               const ReplacingTreeVisitor& visitor) {
  Walk{visitor}.Expression(tree);
}

void VisitTree(duckdb::QueryNode& tree, const ReplacingTreeVisitor& visitor) {
  Walk{visitor}.Query(tree);
}

void VisitTree(const duckdb::ParsedExpression& tree, const TreeReader& reader) {
  Walk{reader}.Expression(tree);
}

void VisitTree(const duckdb::TableRef& tree, const TreeReader& reader) {
  Walk{reader}.Relation(tree);
}

void VisitTree(const duckdb::QueryNode& tree, const TreeReader& reader) {
  Walk{reader}.Query(tree);
}

void VisitTree(const duckdb::ParsedExpression& tree,
               const ScopedTreeReader& reader) {
  Walk{reader}.Expression(tree);
}

void VisitTree(const duckdb::QueryNode& tree, const ScopedTreeReader& reader) {
  Walk{reader}.Query(tree);
}

}  // namespace sdb::catalog
