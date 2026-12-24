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
#include <vector>

namespace sdb::catalog {
namespace {

class Walk {
 public:
  explicit Walk(const TreeVisitor& visitor) : _visitor{visitor} {}

  void Expression(duckdb::ParsedExpression& node) {
    duckdb::StackDepth::Check();
    for (auto& child : node.ChildrenMutable()) {
      Expression(*child);
    }
    switch (node.GetExpressionClass()) {
      case duckdb::ExpressionClass::CAST:
        Expression(node.Cast<duckdb::CastExpression>().TargetTypeMutable());
        break;
      case duckdb::ExpressionClass::SUBQUERY:
        Query(*node.Cast<duckdb::SubqueryExpression>().SubqueryMutable()->node);
        break;
      default:
        break;
    }
    _visitor.expression(node);
  }

  void Query(duckdb::QueryNode& node) {
    duckdb::StackDepth::Check();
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
  void Expression(std::unique_ptr<duckdb::ParsedExpression>& node) {
    if (node) {
      Expression(*node);
    }
  }

  void Expressions(
    std::vector<std::unique_ptr<duckdb::ParsedExpression>>& nodes) {
    for (auto& node : nodes) {
      Expression(node);
    }
  }

  void Orders(std::vector<duckdb::OrderByNode>& orders) {
    for (auto& order : orders) {
      Expression(order.expression);
    }
  }

  void Query(std::unique_ptr<duckdb::QueryNode>& node) {
    if (node) {
      Query(*node);
    }
  }

  void Query(std::unique_ptr<duckdb::SelectStatement>& statement) {
    if (statement) {
      Query(*statement->node);
    }
  }

  void Relations(std::vector<std::unique_ptr<duckdb::TableRef>>& nodes) {
    for (auto& node : nodes) {
      Relation(node);
    }
  }

  void Set(std::unique_ptr<duckdb::UpdateSetInfo>& set) {
    if (set) {
      Expressions(set->expressions);
      Expression(set->condition);
    }
  }

  void Relation(std::unique_ptr<duckdb::TableRef>& node) {
    if (!node) {
      return;
    }
    duckdb::StackDepth::Check();
    Children(*node);
    _visitor.relation(node);
  }

  void Children(duckdb::TableRef& node) {
    switch (node.type) {
      using enum duckdb::TableReferenceType;
      case BASE_TABLE:
        if (auto& at = node.Cast<duckdb::BaseTableRef>().at_clause) {
          Expression(at->ExpressionMutable());
        }
        return;
      case JOIN: {
        auto& join = node.Cast<duckdb::JoinRef>();
        Relation(join.left);
        Relation(join.right);
        Expression(join.condition);
        Expressions(join.duplicate_eliminated_columns);
        Expression(join.ranking_expression);
        return;
      }
      case SUBQUERY:
        Query(node.Cast<duckdb::SubqueryRef>().subquery);
        return;
      case TABLE_FUNCTION: {
        auto& function = node.Cast<duckdb::TableFunctionRef>();
        Expression(function.function);
        Query(function.subquery);
        return;
      }
      case EXPRESSION_LIST:
        for (auto& row : node.Cast<duckdb::ExpressionListRef>().values) {
          Expressions(row);
        }
        return;
      case PIVOT: {
        auto& pivot = node.Cast<duckdb::PivotRef>();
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
        Query(node.Cast<duckdb::ShowRef>().query);
        return;
      case MATCH_RECOGNIZE: {
        auto& match = node.Cast<duckdb::MatchRecognizeRef>();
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

  void Children(duckdb::QueryNode& node) {
    switch (node.type) {
      using enum duckdb::QueryNodeType;
      case SELECT_NODE: {
        auto& select = node.Cast<duckdb::SelectNode>();
        Relation(select.from_table);
        Expressions(select.select_list);
        Expression(select.where_clause);
        Expressions(select.groups.group_expressions);
        Expression(select.having);
        Expression(select.qualify);
        return;
      }
      case SET_OPERATION_NODE:
        for (auto& child : node.Cast<duckdb::SetOperationNode>().children) {
          Query(child);
        }
        return;
      case RECURSIVE_CTE_NODE: {
        auto& recursive = node.Cast<duckdb::RecursiveCTENode>();
        Query(recursive.left);
        Query(recursive.right);
        Expressions(recursive.key_targets);
        return;
      }
      case UPDATE_QUERY_NODE: {
        auto& update = node.Cast<duckdb::UpdateQueryNode>();
        Relation(update.table);
        Relation(update.from_table);
        Set(update.set_info);
        Expressions(update.returning_list);
        return;
      }
      case DELETE_QUERY_NODE: {
        auto& deletion = node.Cast<duckdb::DeleteQueryNode>();
        Relation(deletion.table);
        Relations(deletion.using_clauses);
        Expression(deletion.condition);
        Expressions(deletion.returning_list);
        Relations(deletion.truncate_group);
        return;
      }
      case INSERT_QUERY_NODE: {
        auto& insert = node.Cast<duckdb::InsertQueryNode>();
        Query(insert.select_statement);
        Relation(insert.table_ref);
        if (insert.on_conflict_info) {
          Set(insert.on_conflict_info->set_info);
          Expression(insert.on_conflict_info->condition);
        }
        Expressions(insert.returning_list);
        return;
      }
      case MERGE_QUERY_NODE: {
        auto& merge = node.Cast<duckdb::MergeQueryNode>();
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
        auto& copy = *node.Cast<duckdb::CopyQueryNode>().info;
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

  void Modifier(duckdb::ResultModifier& modifier) {
    switch (modifier.type) {
      using enum duckdb::ResultModifierType;
      case LIMIT_MODIFIER: {
        auto& limit = modifier.Cast<duckdb::LimitModifier>();
        Expression(limit.limit);
        Expression(limit.offset);
        return;
      }
      case ORDER_MODIFIER:
        Orders(modifier.Cast<duckdb::OrderModifier>().orders);
        return;
      case DISTINCT_MODIFIER:
        Expressions(
          modifier.Cast<duckdb::DistinctModifier>().distinct_on_targets);
        return;
    }
    SDB_ASSERT(false);
  }

  const TreeVisitor& _visitor;
};

template<typename Tree>
void Read(const Tree& tree, const TreeReader& reader) {
  VisitTree(const_cast<Tree&>(tree),
            TreeVisitor{
              .expression = reader.expression,
              .relation =
                [&](std::unique_ptr<duckdb::TableRef>& node) {
                  reader.relation(*node);
                },
              .query = reader.query,
            });
}

}  // namespace

void VisitTree(duckdb::ParsedExpression& tree, const TreeVisitor& visitor) {
  Walk{visitor}.Expression(tree);
}

void VisitTree(duckdb::QueryNode& tree, const TreeVisitor& visitor) {
  Walk{visitor}.Query(tree);
}

void VisitTree(const duckdb::ParsedExpression& tree, const TreeReader& reader) {
  Read(tree, reader);
}

void VisitTree(const duckdb::QueryNode& tree, const TreeReader& reader) {
  Read(tree, reader);
}

}  // namespace sdb::catalog
