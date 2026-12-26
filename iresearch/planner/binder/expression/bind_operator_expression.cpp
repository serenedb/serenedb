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

#include <absl/strings/str_cat.h>

#include "catalog/builtin.hpp"
#include "catalog/kind.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_parameter_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"

namespace duckdb {
namespace {

bool ReadsAsLambda(const OperatorExpression& op) {
  if (op.GetExpressionType() != ExpressionType::ARROW) {
    return false;
  }
  identifier_set_t names;
  ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
    *op.GetChildren()[0], [&](const ColumnRefExpression& name) {
      names.insert(name.GetColumnName());
    });
  bool used = false;
  ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
    *op.GetChildren()[1], [&](const ColumnRefExpression& name) {
      used |= names.contains(name.ColumnNames().front());
    });
  return used;
}

}  // namespace

LogicalType ExpressionBinder::ResolveNotType(
  OperatorExpression& op, std::vector<std::unique_ptr<Expression>>& children) {
  // NOT expression, cast child to BOOLEAN
  D_ASSERT(children.size() == 1);
  children[0] = BoundCastExpression::AddCastToType(
    binder, std::move(children[0]), LogicalType::BOOLEAN);
  return LogicalType(LogicalTypeId::BOOLEAN);
}

LogicalType ExpressionBinder::ResolveCoalesceType(
  OperatorExpression& op, std::vector<std::unique_ptr<Expression>>& children) {
  if (children.empty()) {
    throw InternalException("IN requires at least a single child node");
  }
  // get the maximum type from the children
  LogicalType max_type =
    ExpressionBinder::GetExpressionReturnType(*children[0]);
  bool is_in_operator =
    (op.GetExpressionType() == ExpressionType::COMPARE_IN ||
     op.GetExpressionType() == ExpressionType::COMPARE_NOT_IN);
  for (idx_t i = 1; i < children.size(); i++) {
    auto child_return = ExpressionBinder::GetExpressionReturnType(*children[i]);
    if (is_in_operator) {
      // If it's IN/NOT_IN operator, adjust DECIMAL and VARCHAR returned type.
      if (!BoundComparisonExpression::TryBindComparison(
            context, max_type, child_return, max_type,
            op.GetExpressionType())) {
        throw BinderException(
          op,
          "Cannot mix values of type %s and %s in %s clause - an explicit cast "
          "is required",
          max_type.ToString(), child_return.ToString(),
          op.GetExpressionType() == ExpressionType::COMPARE_IN ? "IN"
                                                               : "NOT IN");
      }
    } else {
      // If it's COALESCE operator, don't do extra adjustment.
      if (!LogicalType::TryGetMaxLogicalType(context, max_type, child_return,
                                             max_type)) {
        throw BinderException(op,
                              "Cannot mix values of type %s and %s in COALESCE "
                              "operator - an explicit cast is required",
                              max_type.ToString(), child_return.ToString());
      }
    }
  }

  // cast all children to the same type
  for (auto& child : children) {
    child =
      BoundCastExpression::AddCastToType(binder, std::move(child), max_type);
    if (is_in_operator) {
      // If it's IN/NOT_IN operator, push collation functions.
      ExpressionBinder::PushCollation(context, child, max_type,
                                      CollationType::EQUALITY_COLLATIONS);
    }
  }
  return max_type;
}

LogicalType ExpressionBinder::ResolveOperatorType(
  OperatorExpression& op, std::vector<std::unique_ptr<Expression>>& children) {
  switch (op.GetExpressionType()) {
    case ExpressionType::OPERATOR_IS_NULL:
    case ExpressionType::OPERATOR_IS_NOT_NULL:
      // IS (NOT) NULL always returns a boolean, and does not cast its children
      if (!children[0]->GetReturnType().IsValid()) {
        throw ParameterNotResolvedException();
      }
      return LogicalType::BOOLEAN;
    case ExpressionType::COMPARE_IN:
    case ExpressionType::COMPARE_NOT_IN:
      ResolveCoalesceType(op, children);
      // (NOT) IN always returns a boolean
      return LogicalType::BOOLEAN;
    case ExpressionType::OPERATOR_COALESCE: {
      return ResolveCoalesceType(op, children);
    }
    case ExpressionType::OPERATOR_TRY: {
      return children[0]->GetReturnType();
    }
    case ExpressionType::OPERATOR_NOT:
      return ResolveNotType(op, children);
    default:
      throw InternalException(
        "Unrecognized expression type for ResolveOperatorType");
  }
}

BindResult ExpressionBinder::BindGroupingFunction(OperatorExpression& op,
                                                  idx_t depth) {
  return BindResult("GROUPING function is not supported here");
}

BindResult ExpressionBinder::BindOperatorAsFunction(
  OperatorExpression& op, std::string_view builtin,
  std::vector<std::unique_ptr<Expression>> children) {
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments;
  arguments.reserve(children.size());
  for (auto& child : children) {
    arguments.emplace_back(Identifier(), std::move(child));
  }
  const auto* function = sdb::catalog::Builtins::Get().Find(
    sdb::catalog::Kind::ScalarFunction, builtin);
  return BindCall(*function, std::move(arguments), false,
                  op.GetQueryLocation());
}

//! GROUPING cannot go through DispatchToScope: it is not bound by the scope's
//! BindExpression but by its BindGroupingFunction, which is what registers the
//! grouping set on that scope's select node. The correlated-column registration
//! DispatchToScope would have done is therefore repeated here.
BindResult ExpressionBinder::BindGroupingInEnclosingScope(
  OperatorExpression& op,
  std::vector<std::reference_wrapper<ParsedExpression>>& children, idx_t owner,
  idx_t depth) {
  ErrorData bind_error;
  for (optional_idx scope = owner; scope.IsValid();
       scope = ResolveOuterGroup(children, scope.GetIndex() + 1)) {
    // BindGroupingFunction qualifies the children against the scope binding
    // them, so bind a copy and leave the original intact for the scopes further
    // out
    auto attempt = op.Copy();
    auto result = ScopeAt(scope.GetIndex())
                    .BindGroupingFunction(attempt->Cast<OperatorExpression>(),
                                          depth + scope.GetIndex());
    if (!result.HasError()) {
      ExtractCorrelatedExpressions(binder, *result.expression);
      return result;
    }
    if (!bind_error.HasError()) {
      bind_error = std::move(result.error);
    }
  }
  return BindResult(std::move(bind_error));
}

BindResult ExpressionBinder::BindExpression(OperatorExpression& op,
                                            idx_t depth) {
  auto operator_type = op.GetExpressionType();
  if (operator_type == ExpressionType::GROUPING_FUNCTION) {
    // GROUPING reports on the groups of a query, so it belongs to the innermost
    // level that groups by all of its arguments
    if (!binder.GetEnclosingScopes().empty()) {
      std::vector<std::reference_wrapper<ParsedExpression>> children;
      for (auto& child : op.GetChildrenMutable()) {
        children.push_back(*child);
      }
      auto owner = ResolveOuterGroup(children, 0);
      if (owner.IsValid() && owner.GetIndex() != 0) {
        return BindGroupingInEnclosingScope(op, children, owner.GetIndex(),
                                            depth);
      }
    }
    return BindGroupingFunction(op, depth);
  }

  // Bind the children of the operator expression. We already create bound
  // expressions. Only those children that trigger an error are not yet bound.
  ErrorData error;
  std::vector<std::unique_ptr<Expression>> children;
  if (operator_type == ExpressionType::OPERATOR_TRY) {
    D_ASSERT(op.GetChildrenMutable().size() == 1);
    inside_try = true;
    children.push_back(BindChild(op.GetChildrenMutable()[0], depth, error));
    inside_try = false;
  } else {
    for (idx_t i = 0; i < op.GetChildrenMutable().size(); i++) {
      if (operator_type == ExpressionType::STRUCT_EXTRACT && i == 1 &&
          children[0]) {
        SpellField(binder, children[0]->GetReturnType(),
                   *op.GetChildrenMutable()[1]);
      }
      children.push_back(BindChild(op.GetChildrenMutable()[i], depth, error));
    }
  }

  if (error.HasError()) {
    if (ReadsAsLambda(op)) {
      auto extra_info = error.ExtraInfo();
      extra_info["hint"] = LAMBDA_SYNTAX_HINT;
      return BindResult(BinderException(extra_info, error.RawMessage()));
    }
    return BindResult(std::move(error));
  }

  // some operators are really scalar functions over the same children
  std::string_view function_name;
  switch (op.GetExpressionType()) {
    case ExpressionType::OPERATOR_UNPACK:
      return BindResult(
        "UNPACK not allowed here, should have been resolved earlier");
    case ExpressionType::ARRAY_EXTRACT: {
      auto& b_exp = *children[0];
      const auto& b_exp_type = b_exp.GetReturnType();
      if (b_exp_type.id() == LogicalTypeId::MAP) {
        function_name = "map_extract_value";
      } else if (b_exp_type.IsJSONType() && children.size() == 2) {
        function_name = "json_extract";
        auto& i_exp = *children[1];
        if (i_exp.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
            !i_exp.Cast<BoundConstantExpression>().GetValue().IsNull()) {
          auto& const_exp = i_exp.Cast<BoundConstantExpression>();
          if (const_exp.GetReturnType().IsNumeric()) {
            const_exp.SetValue(
              const_exp.GetValue().DefaultCastAs(LogicalType::BIGINT));
            const_exp.SetReturnType(LogicalType::BIGINT);
          }
        }
      } else if (b_exp_type.id() == LogicalTypeId::VARIANT &&
                 children.size() == 2) {
        function_name = "variant_extract";
        auto& i_exp = *children[1];
        if (i_exp.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
          auto& const_exp = i_exp.Cast<BoundConstantExpression>();
          if (!const_exp.GetValue().IsNull() &&
              const_exp.GetReturnType().IsIntegral()) {
            const_exp.SetValue(
              const_exp.GetValue().DefaultCastAs(LogicalType::UINTEGER, true));
            const_exp.SetReturnType(LogicalType::UINTEGER);
          }
        }
      } else {
        function_name = "array_extract";
      }
      break;
    }
    case ExpressionType::ARRAY_SLICE:
      function_name = "array_slice";
      break;
    case ExpressionType::STRUCT_EXTRACT: {
      D_ASSERT(children.size() == 2);
      auto& extract_exp = *children[0];
      if (extract_exp.HasParameter() ||
          extract_exp.GetReturnType().id() == LogicalTypeId::UNKNOWN) {
        throw ParameterNotResolvedException();
      }
      auto& name_exp = *children[1];
      const auto& extract_expr_type = extract_exp.GetReturnType();
      if (!HasFields(extract_expr_type)) {
        const bool is_row = extract_expr_type.id() == LogicalTypeId::TUPLE;
        return BindResult(BinderException(
          Exception::InitializeExtraInfo(
            is_row ? "COLUMN_NOT_FOUND" : "WRONG_OBJECT_TYPE", {}),
          absl::StrCat(
            "Cannot extract field ", name_exp.ToString(), " from expression \"",
            extract_exp.ToString(),
            "\" because it is not a struct, union, map, json or geometry")));
      }
      if (extract_expr_type.id() == LogicalTypeId::UNION) {
        function_name = "union_extract";
      } else if (extract_expr_type.id() == LogicalTypeId::MAP) {
        function_name = "map_extract_value";
      } else if (extract_expr_type.id() == LogicalTypeId::VARIANT ||
                 extract_expr_type.IsJSONType()) {
        function_name =
          extract_expr_type.IsJSONType() ? "json_extract" : "variant_extract";
        if (name_exp.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
          auto& const_exp = name_exp.Cast<BoundConstantExpression>();
          if (!const_exp.GetValue().IsNull()) {
            const_exp.SetValue(const_exp.GetValue().ToString());
            const_exp.SetReturnType(LogicalType::VARCHAR);
          }
        }
      } else if (extract_expr_type.id() == LogicalTypeId::GEOMETRY) {
        function_name = "vertex_extract";
      } else {
        function_name = "struct_extract";
      }
      break;
    }
    case ExpressionType::ARRAY_CONSTRUCTOR:
      function_name = "list_value";
      break;
    case ExpressionType::ARROW:
      function_name = "json_extract";
      break;
    case ExpressionType::OPERATOR_TRY: {
      auto& expr = *children[0];
      if (expr.HasSubquery()) {
        throw BinderException(
          "TRY can not be used in combination with a scalar subquery");
      }
      if (expr.IsVolatile()) {
        throw BinderException(
          "TRY can not be used in combination with a volatile function");
      }
      break;
    }
    default:
      break;
  }
  if (!function_name.empty()) {
    return BindOperatorAsFunction(op, function_name, std::move(children));
  }
  if ((operator_type == ExpressionType::COMPARE_IN ||
       operator_type == ExpressionType::COMPARE_NOT_IN) &&
      children.size() == 1) {
    return BindResult(std::make_unique<BoundConstantExpression>(
      Value::BOOLEAN(operator_type == ExpressionType::COMPARE_NOT_IN)));
  }

  // now resolve the types
  LogicalType result_type = ResolveOperatorType(op, children);
  if (op.GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
    if (children.empty()) {
      throw BinderException("COALESCE needs at least one child");
    }
    if (children.size() == 1) {
      return BindResult(std::move(children[0]));
    }
  }

  auto result = std::make_unique<BoundOperatorExpression>(
    op.GetExpressionType(), result_type);
  for (auto& child : children) {
    result->GetChildrenMutable().push_back(std::move(child));
  }
  return BindResult(std::move(result));
}

}  // namespace duckdb
