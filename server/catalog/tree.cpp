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

#include "catalog/tree.h"

#include <iresearch/common/stack_depth.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/subquery_expression.hpp>
#include <iresearch/parser/parsed_data/copy_info.hpp>
#include <iresearch/parser/query_node/copy_query_node.hpp>
#include <iresearch/parser/query_node/delete_query_node.hpp>
#include <iresearch/parser/query_node/insert_query_node.hpp>
#include <iresearch/parser/query_node/merge_query_node.hpp>
#include <iresearch/parser/query_node/recursive_cte_node.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/query_node/set_operation_node.hpp>
#include <iresearch/parser/query_node/update_query_node.hpp>
#include <iresearch/parser/statement/insert_statement.hpp>
#include <iresearch/parser/statement/merge_into_statement.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <iresearch/parser/statement/update_statement.hpp>
#include <iresearch/parser/tableref/at_clause.hpp>
#include <iresearch/parser/tableref/list.hpp>
#include <iresearch/parser/tableref/match_recognize_ref.hpp>
#include <iresearch/utils/assert.hpp>
#include <type_traits>
#include <vector>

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
          *node.template Cast<duckdb::CastExpression>().GetTargetType());
        break;
      case duckdb::ExpressionClass::SUBQUERY: {
        auto& subquery = node.template Cast<duckdb::SubqueryExpression>();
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

  void Query(Seen<duckdb::QueryNode>& node) {
    duckdb::StackDepth::Check();
    if constexpr (std::is_same_v<Visitor, ScopedTreeReader>) {
      _visitor.enter(node);
    }
    for (auto& entry : node.cte_map.map) {
      auto& cte = *entry.second;
      Query(cte.query_node);
      Expressions(cte.key_targets);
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
    duckdb::StackDepth::Check();
    Children(*node);
    if constexpr (kReads) {
      _visitor.relation(*node);
    } else {
      _visitor.relation(node);
    }
  }

  void Children(Seen<duckdb::TableRef>& node) {
    switch (node.type) {
      using enum duckdb::TableReferenceType;
      case BASE_TABLE:
        if (auto& at = node.template Cast<duckdb::BaseTableRef>().at_clause) {
          Expression(at->GetExpression());
        }
        return;
      case JOIN: {
        auto& join = node.template Cast<duckdb::JoinRef>();
        Relation(join.left);
        Relation(join.right);
        Expression(join.condition);
        Expressions(join.duplicate_eliminated_columns);
        Expression(join.ranking_expression);
        return;
      }
      case SUBQUERY:
        Query(node.template Cast<duckdb::SubqueryRef>().subquery);
        return;
      case TABLE_FUNCTION:
        Expression(node.template Cast<duckdb::TableFunctionRef>().function);
        return;
      case EXPRESSION_LIST:
        for (auto& row :
             node.template Cast<duckdb::ExpressionListRef>().values) {
          Expressions(row);
        }
        return;
      case PIVOT: {
        auto& pivot = node.template Cast<duckdb::PivotRef>();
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
        Query(node.template Cast<duckdb::ShowRef>().query);
        return;
      case MATCH_RECOGNIZE: {
        auto& match = node.template Cast<duckdb::MatchRecognizeRef>();
        Relation(match.input);
        Expressions(match.config->partition_expressions);
        Orders(match.config->order_by_expressions);
        Expressions(match.config->measures_expression_list);
        Expressions(match.config->defines_expression_list);
        Expression(match.config->pattern);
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
        auto& select = node.template Cast<duckdb::SelectNode>();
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
             node.template Cast<duckdb::SetOperationNode>().children) {
          Query(child);
        }
        return;
      case RECURSIVE_CTE_NODE: {
        auto& recursive = node.template Cast<duckdb::RecursiveCTENode>();
        Query(recursive.left);
        Query(recursive.right);
        Expressions(recursive.key_targets);
        return;
      }
      case UPDATE_QUERY_NODE: {
        auto& update = node.template Cast<duckdb::UpdateQueryNode>();
        Relation(update.table);
        Relation(update.from_table);
        Set(update.set_info);
        Expressions(update.returning_list);
        return;
      }
      case DELETE_QUERY_NODE: {
        auto& deletion = node.template Cast<duckdb::DeleteQueryNode>();
        Relation(deletion.table);
        Relations(deletion.using_clauses);
        Expression(deletion.condition);
        Expressions(deletion.returning_list);
        return;
      }
      case INSERT_QUERY_NODE: {
        auto& insert = node.template Cast<duckdb::InsertQueryNode>();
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
        auto& merge = node.template Cast<duckdb::MergeQueryNode>();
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
        auto& copy = *node.template Cast<duckdb::CopyQueryNode>().info;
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
        auto& limit = modifier.template Cast<duckdb::LimitModifier>();
        Expression(limit.limit);
        Expression(limit.offset);
        return;
      }
      case ORDER_MODIFIER:
        Orders(modifier.template Cast<duckdb::OrderModifier>().orders);
        return;
      case DISTINCT_MODIFIER:
        Expressions(modifier.template Cast<duckdb::DistinctModifier>()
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
