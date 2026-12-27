////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/parser/parsed_expression_iterator.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/expression/list.hpp"
#include "server/parser/info/copy.hpp"
#include "server/parser/query_node.hpp"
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
#include "server/parser/tableref/list.hpp"
#include "server/parser/tableref/match_recognize.hpp"

namespace duckdb {

void ParsedExpressionIterator::EnumerateChildren(
  const ParsedExpression& expression,
  const std::function<void(const ParsedExpression& child)>& callback) {
  StackDepth::Check();
  for (const auto& child : expression.Children()) {
    callback(child);
  }
}

void ParsedExpressionIterator::EnumerateChildren(
  ParsedExpression& expr,
  const std::function<void(ParsedExpression& child)>& callback) {
  EnumerateChildren(expr, [&](std::unique_ptr<ParsedExpression>& child) {
    D_ASSERT(child);
    callback(*child);
  });
}

void ParsedExpressionIterator::EnumerateChildren(
  ParsedExpression& expr,
  const std::function<void(std::unique_ptr<ParsedExpression>& child)>&
    callback) {
  StackDepth::Check();
  for (auto& child : expr.ChildrenMutable()) {
    callback(child);
  }
}

void ParsedExpressionIterator::EnumerateQueryNodeModifiers(
  QueryNode& node,
  const std::function<void(std::unique_ptr<ParsedExpression>& child)>&
    callback) {
  for (auto& modifier : node.modifiers) {
    switch (modifier->type) {
      case ResultModifierType::LIMIT_MODIFIER: {
        auto& limit_modifier = downCast<LimitModifier>(*modifier);
        if (limit_modifier.limit) {
          callback(limit_modifier.limit);
        }
        if (limit_modifier.offset) {
          callback(limit_modifier.offset);
        }
      } break;
      case ResultModifierType::ORDER_MODIFIER: {
        auto& order_modifier = downCast<OrderModifier>(*modifier);
        for (auto& order : order_modifier.orders) {
          callback(order.expression);
        }
      } break;

      case ResultModifierType::DISTINCT_MODIFIER: {
        auto& distinct_modifier = downCast<DistinctModifier>(*modifier);
        for (auto& target : distinct_modifier.distinct_on_targets) {
          callback(target);
        }
      } break;

      // do nothing
      default:
        break;
    }
  }
}

void ParsedExpressionIterator::EnumerateTableRefChildren(
  TableRef& ref,
  const std::function<void(std::unique_ptr<ParsedExpression>& child)>&
    expr_callback,
  const std::function<void(TableRef& ref)>& ref_callback) {
  StackDepth::Check();
  switch (ref.type) {
    case TableReferenceType::EXPRESSION_LIST: {
      auto& el_ref = downCast<ExpressionListRef>(ref);
      for (idx_t i = 0; i < el_ref.values.size(); i++) {
        for (idx_t j = 0; j < el_ref.values[i].size(); j++) {
          expr_callback(el_ref.values[i][j]);
        }
      }
      break;
    }
    case TableReferenceType::JOIN: {
      auto& j_ref = downCast<JoinRef>(ref);
      EnumerateTableRefChildren(*j_ref.left, expr_callback, ref_callback);
      EnumerateTableRefChildren(*j_ref.right, expr_callback, ref_callback);
      if (j_ref.condition) {
        expr_callback(j_ref.condition);
      }
      if (j_ref.ranking_expression) {
        expr_callback(j_ref.ranking_expression);
      }
      break;
    }
    case TableReferenceType::PIVOT: {
      auto& p_ref = downCast<PivotRef>(ref);
      EnumerateTableRefChildren(*p_ref.source, expr_callback, ref_callback);
      for (auto& aggr : p_ref.aggregates) {
        expr_callback(aggr);
      }
      for (auto& pivot : p_ref.pivots) {
        for (auto& expr : pivot.pivot_expressions) {
          expr_callback(expr);
        }
        for (auto& entry : pivot.entries) {
          if (entry.expr) {
            expr_callback(entry.expr);
          }
        }
        if (pivot.subquery) {
          EnumerateQueryNodeChildren(*pivot.subquery, expr_callback,
                                     ref_callback);
        }
      }
      break;
    }
    case TableReferenceType::SUBQUERY: {
      auto& sq_ref = downCast<SubqueryRef>(ref);
      EnumerateQueryNodeChildren(*sq_ref.subquery->node, expr_callback,
                                 ref_callback);
      break;
    }
    case TableReferenceType::TABLE_FUNCTION: {
      auto& tf_ref = downCast<TableFunctionRef>(ref);
      expr_callback(tf_ref.function);
      break;
    }
    case TableReferenceType::MATCH_RECOGNIZE: {
      auto& mr_ref = downCast<MatchRecognizeRef>(ref);
      for (auto& expr : mr_ref.config->partition_expressions) {
        expr_callback(expr);
      }
      for (auto& order : mr_ref.config->order_by_expressions) {
        expr_callback(order.expression);
      }
      for (auto& expr : mr_ref.config->measures_expression_list) {
        expr_callback(expr);
      }
      for (auto& expr : mr_ref.config->defines_expression_list) {
        expr_callback(expr);
      }
      if (mr_ref.config->pattern) {
        expr_callback(mr_ref.config->pattern);
      }
      if (mr_ref.input) {
        EnumerateTableRefChildren(*mr_ref.input, expr_callback, ref_callback);
      }
      break;
    }
    case TableReferenceType::GRAPH_TABLE: {
      auto& graph = downCast<GraphTableRef>(ref);
      const auto enumerate = [&](
                               this const auto& self,
                               std::vector<GraphElementPattern>& path) -> void {
        for (auto& element : path) {
          if (element.where_clause) {
            expr_callback(element.where_clause);
          }
          if (element.cost) {
            expr_callback(element.cost);
          }
          self(element.path);
        }
      };
      for (auto& function : graph.functions) {
        expr_callback(function);
      }
      for (auto& path : graph.path_patterns) {
        enumerate(path.elements);
      }
      if (graph.where_clause) {
        expr_callback(graph.where_clause);
      }
      for (auto& column : graph.columns) {
        expr_callback(column);
      }
      break;
    }
    case TableReferenceType::BASE_TABLE:
      if (auto& at_clause = downCast<BaseTableRef>(ref).at_clause) {
        expr_callback(at_clause->GetExpression());
      }
      break;
    case TableReferenceType::SHOW_REF:
      if (auto& query = downCast<ShowRef>(ref).query) {
        EnumerateQueryNodeChildren(*query, expr_callback, ref_callback);
      }
      break;
    case TableReferenceType::EMPTY_FROM:
    case TableReferenceType::FILE:
    case TableReferenceType::COLUMN_DATA:
      // these TableRefs do not need to be unfolded
      break;
    case TableReferenceType::INVALID:
    case TableReferenceType::CTE:
    case TableReferenceType::BOUND_TABLE_REF:
      throw NotImplementedException(
        "TableRef type not implemented for traversal");
  }
  ref_callback(ref);
}

void ParsedExpressionIterator::EnumerateQueryNodeChildren(
  QueryNode& node,
  const std::function<void(std::unique_ptr<ParsedExpression>& child)>&
    expr_callback,
  const std::function<void(TableRef& ref)>& ref_callback) {
  StackDepth::Check();
  switch (node.type) {
    case QueryNodeType::RECURSIVE_CTE_NODE: {
      auto& rcte_node = downCast<RecursiveCTENode>(node);
      EnumerateQueryNodeChildren(*rcte_node.left, expr_callback, ref_callback);
      EnumerateQueryNodeChildren(*rcte_node.right, expr_callback, ref_callback);
      for (auto& target : rcte_node.key_targets) {
        expr_callback(target);
      }
      break;
    }
    case QueryNodeType::SELECT_NODE: {
      auto& sel_node = downCast<SelectNode>(node);
      for (idx_t i = 0; i < sel_node.select_list.size(); i++) {
        expr_callback(sel_node.select_list[i]);
      }
      for (idx_t i = 0; i < sel_node.groups.group_expressions.size(); i++) {
        expr_callback(sel_node.groups.group_expressions[i]);
      }
      if (sel_node.where_clause) {
        expr_callback(sel_node.where_clause);
      }
      if (sel_node.having) {
        expr_callback(sel_node.having);
      }
      if (sel_node.qualify) {
        expr_callback(sel_node.qualify);
      }

      if (sel_node.from_table) {
        EnumerateTableRefChildren(*sel_node.from_table, expr_callback,
                                  ref_callback);
      }
      break;
    }
    case QueryNodeType::SET_OPERATION_NODE: {
      auto& setop_node = downCast<SetOperationNode>(node);
      for (auto& child : setop_node.children) {
        EnumerateQueryNodeChildren(*child, expr_callback, ref_callback);
      }
      break;
    }
    case QueryNodeType::UPDATE_QUERY_NODE: {
      auto& upd_node = downCast<UpdateQueryNode>(node);
      if (upd_node.table) {
        EnumerateTableRefChildren(*upd_node.table, expr_callback, ref_callback);
      }
      if (upd_node.from_table) {
        EnumerateTableRefChildren(*upd_node.from_table, expr_callback,
                                  ref_callback);
      }
      if (upd_node.set_info) {
        for (auto& expr : upd_node.set_info->expressions) {
          expr_callback(expr);
        }
        if (upd_node.set_info->condition) {
          expr_callback(upd_node.set_info->condition);
        }
      }
      for (auto& expr : upd_node.returning_list) {
        expr_callback(expr);
      }
      break;
    }
    case QueryNodeType::DELETE_QUERY_NODE: {
      auto& del_node = downCast<DeleteQueryNode>(node);
      if (del_node.table) {
        EnumerateTableRefChildren(*del_node.table, expr_callback, ref_callback);
      }
      for (auto& using_clause : del_node.using_clauses) {
        EnumerateTableRefChildren(*using_clause, expr_callback, ref_callback);
      }
      if (del_node.condition) {
        expr_callback(del_node.condition);
      }
      for (auto& expr : del_node.returning_list) {
        expr_callback(expr);
      }
      break;
    }
    case QueryNodeType::INSERT_QUERY_NODE: {
      auto& ins_node = downCast<InsertQueryNode>(node);
      if (ins_node.select_statement) {
        EnumerateQueryNodeChildren(*ins_node.select_statement->node,
                                   expr_callback, ref_callback);
      }
      for (auto& expr : ins_node.returning_list) {
        expr_callback(expr);
      }
      if (auto& conflict = ins_node.on_conflict_info) {
        for (auto& expr : conflict->target) {
          expr_callback(expr);
        }
        if (conflict->condition) {
          expr_callback(conflict->condition);
        }
        if (auto& set_info = conflict->set_info) {
          for (auto& expr : set_info->expressions) {
            expr_callback(expr);
          }
          if (set_info->condition) {
            expr_callback(set_info->condition);
          }
        }
      }
      break;
    }
    case QueryNodeType::MERGE_QUERY_NODE: {
      auto& merge_node = downCast<MergeQueryNode>(node);
      if (merge_node.target) {
        EnumerateTableRefChildren(*merge_node.target, expr_callback,
                                  ref_callback);
      }
      if (merge_node.source) {
        EnumerateTableRefChildren(*merge_node.source, expr_callback,
                                  ref_callback);
      }
      if (merge_node.join_condition) {
        expr_callback(merge_node.join_condition);
      }
      for (auto& entry : merge_node.actions) {
        for (auto& action : entry.second) {
          if (action->condition) {
            expr_callback(action->condition);
          }
          if (action->update_info) {
            for (auto& expr : action->update_info->expressions) {
              expr_callback(expr);
            }
            if (action->update_info->condition) {
              expr_callback(action->update_info->condition);
            }
          }
          for (auto& expr : action->expressions) {
            expr_callback(expr);
          }
        }
      }
      for (auto& expr : merge_node.returning_list) {
        expr_callback(expr);
      }
      break;
    }
    case QueryNodeType::COPY_QUERY_NODE: {
      auto& copy_node = downCast<CopyQueryNode>(node);
      auto& copy_info = *copy_node.info;
      if (copy_info.select_statement) {
        EnumerateQueryNodeChildren(*copy_info.select_statement, expr_callback,
                                   ref_callback);
      }
      if (copy_info.file_path_expression) {
        expr_callback(copy_info.file_path_expression);
      }
      for (auto& option : copy_info.parsed_options) {
        if (option.second) {
          expr_callback(option.second);
        }
      }
      break;
    }
    default:
      throw NotImplementedException(
        "QueryNode type not implemented for traversal");
  }

  if (!node.modifiers.empty()) {
    EnumerateQueryNodeModifiers(node, expr_callback);
  }

  for (auto& kv : node.cte_map.map) {
    if (kv.second->query_node) {
      EnumerateQueryNodeChildren(*kv.second->query_node, expr_callback,
                                 ref_callback);
    }
  }
}

void ParsedExpressionIterator::VisitExpressionClass(
  const ParsedExpression& expr, ExpressionClass expr_class,
  const std::function<void(const ParsedExpression& child)>& callback) {
  if (expr.GetExpressionClass() == expr_class) {
    callback(expr);
    return;
  }
  ParsedExpressionIterator::EnumerateChildren(
    expr, [&](const ParsedExpression& child) {
      VisitExpressionClass(child, expr_class, callback);
    });
}

void ParsedExpressionIterator::VisitExpressionClassMutable(
  ParsedExpression& expr, ExpressionClass expr_class,
  const std::function<void(ParsedExpression& child)>& callback) {
  if (expr.GetExpressionClass() == expr_class) {
    callback(expr);
    return;
  }
  ParsedExpressionIterator::EnumerateChildren(
    expr, [&](ParsedExpression& child) {
      VisitExpressionClassMutable(child, expr_class, callback);
    });
}

}  // namespace duckdb
