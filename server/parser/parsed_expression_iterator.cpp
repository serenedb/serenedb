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

#include <absl/functional/function_ref.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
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
#include "server/parser/statement/select.hpp"
#include "server/parser/statement/update.hpp"
#include "server/parser/tableref/at_clause.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/expression_list.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/match_recognize.hpp"
#include "server/parser/tableref/pivot.hpp"
#include "server/parser/tableref/show.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/parser/tableref/table_function.hpp"

namespace duckdb {
namespace {

class TreeWalk {
 public:
  TreeWalk(
    absl::FunctionRef<void(std::unique_ptr<ParsedExpression>&)> expression,
    absl::FunctionRef<void(TableRef&)> relation)
    : _expression{expression}, _relation{relation} {}

  void Query(QueryNode& node) {
    StackDepth::Check();
    Children(node);
    Modifiers(node);
    for (auto& entry : node.cte_map.map) {
      Query(entry.second->query_node);
    }
  }

  void Modifiers(QueryNode& node) {
    for (auto& modifier : node.modifiers) {
      Children(*modifier);
    }
  }

  void Relation(TableRef& node) {
    StackDepth::Check();
    Children(node);
    _relation(node);
  }

 private:
  static constexpr bool kScoped = false;

  template<typename T>
  using Seen = T;

  void Expression(std::unique_ptr<ParsedExpression>& node) {
    if (node) {
      _expression(node);
    }
  }

  void Expressions(std::vector<std::unique_ptr<ParsedExpression>>& nodes) {
    for (auto& node : nodes) {
      _expression(node);
    }
  }

  void Query(std::unique_ptr<QueryNode>& node) {
    if (node) {
      Query(*node);
    }
  }

  void Queries(std::vector<std::unique_ptr<QueryNode>>& nodes) {
    for (auto& node : nodes) {
      Query(*node);
    }
  }

  void Relation(std::unique_ptr<TableRef>& node) {
    if (node) {
      Relation(*node);
    }
  }

  void Relations(std::vector<std::unique_ptr<TableRef>>& nodes) {
    for (auto& node : nodes) {
      Relation(*node);
    }
  }

  [[noreturn]] static void Unknown(const QueryNode&) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("QueryNode type not implemented for traversal"));
  }

  [[noreturn]] static void Unknown(const TableRef&) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("TableRef type not implemented for traversal"));
  }

  static void Unknown(const ResultModifier&) {}

#include "server/serialization/children.gen.inc"

  const absl::FunctionRef<void(std::unique_ptr<ParsedExpression>&)> _expression;
  const absl::FunctionRef<void(TableRef&)> _relation;
};

}  // namespace

IRS_NO_INLINE void ParsedExpressionIterator::EnumerateChildren(
  const ParsedExpression& expression,
  absl::FunctionRef<void(const ParsedExpression& child)> callback) {
  StackDepth::Check();
  for (const auto& child : expression.Children()) {
    callback(child);
  }
}

IRS_NO_INLINE void ParsedExpressionIterator::EnumerateChildren(
  ParsedExpression& expr,
  absl::FunctionRef<void(ParsedExpression& child)> callback) {
  EnumerateChildren(expr, [&](std::unique_ptr<ParsedExpression>& child) {
    D_ASSERT(child);
    callback(*child);
  });
}

IRS_NO_INLINE void ParsedExpressionIterator::EnumerateChildren(
  ParsedExpression& expr,
  absl::FunctionRef<void(std::unique_ptr<ParsedExpression>& child)> callback) {
  StackDepth::Check();
  for (auto& child : expr.ChildrenMutable()) {
    callback(child);
  }
}

void ParsedExpressionIterator::EnumerateQueryNodeModifiers(
  QueryNode& node,
  absl::FunctionRef<void(std::unique_ptr<ParsedExpression>& child)> callback) {
  TreeWalk{callback, DefaultRefCallback}.Modifiers(node);
}

void ParsedExpressionIterator::EnumerateTableRefChildren(
  TableRef& ref,
  absl::FunctionRef<void(std::unique_ptr<ParsedExpression>& child)>
    expr_callback,
  absl::FunctionRef<void(TableRef& ref)> ref_callback) {
  TreeWalk{expr_callback, ref_callback}.Relation(ref);
}

void ParsedExpressionIterator::EnumerateQueryNodeChildren(
  QueryNode& node,
  absl::FunctionRef<void(std::unique_ptr<ParsedExpression>& child)>
    expr_callback,
  absl::FunctionRef<void(TableRef& ref)> ref_callback) {
  TreeWalk{expr_callback, ref_callback}.Query(node);
}

void ParsedExpressionIterator::VisitExpressionClass(
  const ParsedExpression& expr, ExpressionClass expr_class,
  absl::FunctionRef<void(const ParsedExpression& child)> callback) {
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
  absl::FunctionRef<void(ParsedExpression& child)> callback) {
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
