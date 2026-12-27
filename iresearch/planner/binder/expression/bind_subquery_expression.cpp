////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/parameter_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/bound_parameter_map.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_subquery_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool TypeIsTuple(const LogicalType& type) {
  return type.id() == LogicalTypeId::TUPLE;
}

static void ExtractSubqueryChildren(
  std::unique_ptr<Expression>& child,
  std::vector<std::unique_ptr<Expression>>& result,
  const std::vector<LogicalType>& types, ExpressionType comparison_type) {
  // two scenarios
  // Single Expression (standard):
  // x IN (...)
  // Multi-Expression/Struct:
  // (a, b) IN (SELECT ...)
  // the latter has an tuple on the LHS that is created by a "ROW" expression
  auto& return_type = child->GetReturnType();
  if (!TypeIsTuple(return_type)) {
    // child is not a tuple struct
    return;
  }
  if (child->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    // not a function
    return;
  }
  auto& function = downCast<BoundFunctionExpression>(*child);
  if (function.Function().GetName() != "row") {
    // not "ROW"
    return;
  }
  // we found (a, b, ...) - we can extract all children of this function
  // note that we don't always want to do this
  if (types.size() == 1 && TypeIsTuple(types[0]) &&
      function.GetChildrenMutable().size() != types.size()) {
    // old case: we have an unnamed struct INSIDE the subquery as well
    // i.e. (a, b) IN (SELECT (a, b) ...)
    // unnesting the struct is guaranteed to throw an error - match the structs
    // against each-other instead
    return;
  }
  // For ordered comparisons (<, <=, >, >=), we cannot extract children
  // because row comparison is lexicographic, not element-wise
  // e.g. (0, 0) < (1, 0) is TRUE (first element comparison wins)
  // but if we split into separate conditions: 0 < 1 AND 0 < 0, this becomes
  // FALSE Only comparisons whose row semantics are element-wise can be safely
  // split. Row-valued <> is not element-wise under SQL three-valued logic: e.g.
  // (1, 2) <> (1, NULL) yields NULL, not FALSE.
  if (comparison_type != ExpressionType::COMPARE_EQUAL &&
      comparison_type != ExpressionType::COMPARE_DISTINCT_FROM &&
      comparison_type != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
    // Keep the struct intact for row-valued comparisons with non-element-wise
    // semantics.
    return;
  }
  for (auto& row_child : function.GetChildrenMutable()) {
    result.push_back(std::move(row_child));
  }
}

static optional_ptr<std::unique_ptr<ParsedExpression>> UnnestedParameter(
  SubqueryExpression& expr) {
  if (expr.GetSubqueryType() != SubqueryType::ANY || !expr.GetChild()) {
    return nullptr;
  }
  auto& node = *expr.SubqueryMutable()->node;
  if (node.type != QueryNodeType::SELECT_NODE) {
    return nullptr;
  }
  auto& select = downCast<SelectNode>(node);
  if (select.select_list.size() != 1 ||
      select.select_list[0]->GetExpressionClass() !=
        ExpressionClass::FUNCTION) {
    return nullptr;
  }
  auto& unnest = downCast<FunctionExpression>(*select.select_list[0]);
  if (unnest.FunctionName() != "unnest" || unnest.GetArguments().size() != 1) {
    return nullptr;
  }
  auto& argument = unnest.GetArgumentsMutable()[0];
  if (argument.HasName() || argument.GetExpression().GetExpressionClass() !=
                              ExpressionClass::PARAMETER) {
    return nullptr;
  }
  return &argument.GetExpressionMutable();
}

static void AddOuterColumns(Binder& binder, const Binder& subquery) {
  for (idx_t i = 0; i < subquery.correlated_columns.size(); i++) {
    CorrelatedColumnInfo corr = subquery.correlated_columns[i];
    if (corr.depth > 1) {
      // depth > 1, the column references the query ABOVE the current one
      // add to the set of correlated columns for THIS query
      corr.depth -= 1;
      binder.AddCorrelatedColumn(corr);
    }
  }
}

BindResult ExpressionBinder::BindExpression(SubqueryExpression& expr,
                                            idx_t depth) {
  if (inside_try) {
    throw BinderException(
      "TRY can not be used in combination with a scalar subquery");
  }
  if (auto parameter = UnnestedParameter(expr)) {
    return BindOverParameter(expr, *parameter, depth);
  }
  return BindSubquery(expr, nullptr, depth);
}

IRS_NO_INLINE BindResult ExpressionBinder::BindOverParameter(
  SubqueryExpression& expr, std::unique_ptr<ParsedExpression>& parameter,
  idx_t depth) {
  auto child = Bind(expr.GetChildMutable(), depth);
  if (child.HasError()) {
    return child;
  }
  const auto element_type = LogicalType::NormalizeType(
    ExpressionBinder::GetExpressionReturnType(*child.expression));
  auto parameters = binder.GetParameters();
  if (parameters && element_type.IsValid() && !element_type.IsUnknown() &&
      element_type.id() != LogicalTypeId::SQLNULL) {
    const auto parameter_type = parameters->GetReturnType(
      downCast<ParameterExpression>(*parameter).Identifier());
    if (parameter_type.IsUnknown() ||
        parameter_type.id() == LogicalTypeId::STRING_LITERAL) {
      parameter = std::make_unique<CastExpression>(
        LogicalType::LIST(element_type), std::move(parameter));
    }
  }
  return BindSubquery(expr, std::move(child.expression), depth);
}

BindResult ExpressionBinder::BindSubquery(SubqueryExpression& expr,
                                          std::unique_ptr<Expression> child,
                                          idx_t depth) {
  // bind the subquery in its own binder
  auto subquery_binder = Binder::CreateBinder(context, binder);
  subquery_binder->SetInsideSubquery();
  if (expr.IsOfBody()) {
    subquery_binder->StartBody();
  }

  subquery_binder->BeginSubqueryBind(binder, *this);
  auto node = subquery_binder->BindNode(*expr.Subquery()->node);
  subquery_binder->FinishSubqueryBind();
  return FinishSubquery(expr, std::move(subquery_binder), std::move(node),
                        std::move(child), depth);
}

IRS_NO_INLINE BindResult ExpressionBinder::FinishSubquery(
  SubqueryExpression& expr, std::shared_ptr<Binder>&& subquery_binder,
  BoundStatement&& node, std::unique_ptr<Expression>&& bound_child,
  idx_t depth) {
  AddOuterColumns(binder, *subquery_binder);
  // bind the child expression the subquery is compared against, if any
  if (expr.GetChild() && !bound_child) {
    auto child_result = Bind(expr.GetChildMutable(), depth);
    if (child_result.HasError()) {
      return child_result;
    }
    bound_child = std::move(child_result.expression);
  }
  std::vector<std::unique_ptr<Expression>> child_expressions;
  if (expr.GetSubqueryType() != SubqueryType::EXISTS) {
    idx_t expected_columns = 1;
    bool has_unexpanded_struct = false;
    if (expr.GetChild()) {
      auto child = std::move(bound_child);
      // Check if child is an unexpanded struct before extraction
      has_unexpanded_struct = TypeIsTuple(child->GetReturnType());
      ExtractSubqueryChildren(child, child_expressions, node.types,
                              expr.GetComparisonType());
      if (child_expressions.empty()) {
        child_expressions.push_back(std::move(child));
      }
      expected_columns = child_expressions.size();
    }
    // If we keep a row-valued child intact, we still need to distinguish
    // between: (1) a subquery that returns a single row/struct value and (2) a
    // subquery that returns multiple scalar columns that should match the row
    // width.
    if (has_unexpanded_struct && expected_columns == 1 &&
        TypeIsTuple(child_expressions[0]->GetReturnType())) {
      const auto struct_child_count =
        StructType::GetChildCount(child_expressions[0]->GetReturnType());
      const bool subquery_returns_single_struct =
        node.types.size() == 1 && TypeIsTuple(node.types[0]);
      if (!subquery_returns_single_struct) {
        // The child is a row with N elements, so a scalar/multi-column subquery
        // must expose N columns. This preserves the historical width mismatch
        // error for cases like: (a, b) = ALL(SELECT 1)
        expected_columns = struct_child_count;
      }
    }
    if (node.types.size() != expected_columns) {
      throw BinderException(expr, "Subquery returns %zu columns - expected %d",
                            node.types.size(), expected_columns);
    }
  }
  LogicalType return_type = expr.GetSubqueryType() == SubqueryType::SCALAR
                              ? node.types[0]
                              : LogicalType(LogicalTypeId::BOOLEAN);
  if (return_type.id() == LogicalTypeId::UNKNOWN) {
    return_type = LogicalType::SQLNULL;
  }

  auto result = std::make_unique<BoundSubqueryExpression>(return_type);
  if (expr.GetSubqueryType() == SubqueryType::ANY) {
    // ANY comparison
    // cast child and subquery child to equivalent types
    // Special case: if we have a single struct child and multiple subquery
    // types, this means we kept the struct intact for ordered comparison (e.g.,
    // (a,b) < ANY(...))
    if (child_expressions.size() == 1 && node.types.size() > 1 &&
        TypeIsTuple(child_expressions[0]->GetReturnType())) {
      auto& child = child_expressions[0];
      auto child_type = ExpressionBinder::GetExpressionReturnType(*child);
      auto subquery_type = LogicalType::TUPLE(node.types);
      LogicalType compare_type;
      if (!LogicalType::TryGetMaxLogicalType(context, child_type, subquery_type,
                                             compare_type)) {
        throw BinderException(
          expr,
          "Cannot compare values of type %s and %s in IN/ANY/ALL clause - an "
          "explicit cast is required",
          child_type.ToString(), subquery_type);
      }
      child = BoundComparisonExpression::CastOperand(binder, std::move(child),
                                                     compare_type);
      result->GetChildrenMutable().push_back(std::move(child));
      for (idx_t child_idx = 0; child_idx < node.types.size(); child_idx++) {
        auto& subquery_child_type = node.types[child_idx];
        result->ChildTypesMutable().push_back(subquery_child_type);
        result->ChildTargetsMutable().push_back(
          StructType::GetChildType(compare_type, child_idx));
      }
    } else {
      // Standard case: either no struct or struct was extracted into separate
      // expressions
      for (idx_t child_idx = 0; child_idx < child_expressions.size();
           child_idx++) {
        auto& child = child_expressions[child_idx];
        auto child_type = ExpressionBinder::GetExpressionReturnType(*child);
        auto& subquery_type = node.types[child_idx];
        LogicalType compare_type;
        if (!LogicalType::TryGetMaxLogicalType(context, child_type,
                                               subquery_type, compare_type)) {
          throw BinderException(
            expr,
            "Cannot compare values of type %s and %s in IN/ANY/ALL clause - an "
            "explicit cast is required",
            child_type.ToString(), subquery_type);
        }
        if (child_type.id() == LogicalTypeId::ENUM ||
            subquery_type.id() == LogicalTypeId::ENUM) {
          compare_type = BoundComparisonExpression::BindComparison(
            context, child_type, subquery_type, expr.GetComparisonType());
        }
        child = BoundComparisonExpression::CastOperand(binder, std::move(child),
                                                       compare_type);
        result->ChildTypesMutable().push_back(subquery_type);
        result->ChildTargetsMutable().push_back(compare_type);
        result->GetChildrenMutable().push_back(std::move(child));
      }
    }
  }
  result->GetBinderMutable() = std::move(subquery_binder);
  result->SubqueryMutable() = std::move(node);
  result->SubqueryTypeMutable() = expr.GetSubqueryType();
  result->ComparisonTypeMutable() = expr.GetComparisonType();
  if (expr.IsPerCall()) {
    result->SetPerCall();
  }

  return BindResult(std::move(result));
}

}  // namespace duckdb
