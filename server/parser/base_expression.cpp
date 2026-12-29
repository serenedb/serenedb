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

#include "server/parser/base_expression.hpp"

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/types/builtin.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/collate.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/unbound_type.hpp"

namespace duckdb {

static bool IsArrayType(const TypeExpression& type) {
  const auto& name = type.GetTypeName();
  const auto count = type.GetChildren().size();
  return !type.GetQualifiedName().IsQualified() &&
         ((name == "list" && count == 1) || (name == "array" && count == 2));
}

static std::string ColumnNameOfType(const TypeExpression& written) {
  auto type = &written;
  while (IsArrayType(*type)) {
    type = &downCast<TypeExpression>(*type->GetChildren()[0]);
  }
  const auto& name = type->GetTypeName().GetIdentifierName();
  if (name == "timestamp_s" || name == "timestamp_ms" ||
      name == "timestamp_ns") {
    return "timestamp";
  }
  const auto* builtin =
    type->GetQualifiedName().IsQualified()
      ? nullptr
      : sdb::catalog::Builtins::Get().Find(sdb::catalog::Kind::Type, name);
  if (!builtin || builtin->header.oid <
                    static_cast<sdb::catalog::Oid>(irs::pg::kSdbTypeAliases)) {
    return name;
  }
  const auto& meant = builtin->As<sdb::catalog::TypeDefinition>().type;
  const auto* row = irs::pg::FindBaseType(irs::pg::CatalogTypeOid(meant));
  if (!row || irs::pg::BuiltinLogicalType(*row).id() != meant.id()) {
    return name;
  }
  return std::string{
    irs::pg::FindBaseType(
      irs::pg::CatalogTypeOid(UnboundType::TryDefaultBind(*type)))
      ->name};
}

// Port of PostgreSQL's FigureColnameInternal.
// Returns: 0 = no name found, 1 = weak name (type cast), 2 = strong name.
// Caller uses "?column?" as fallback when strength is 0.
static int FigureColnameInternal(const BaseExpression& expr,
                                 std::string& name) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF: {
      auto& column_ref = downCast<ColumnRefExpression>(expr);
      name = column_ref.GetColumnName().GetIdentifierName();
      return 2;
    }
    case ExpressionClass::FUNCTION: {
      auto& function = downCast<FunctionExpression>(expr);
      if (function.IsOperator()) {
        return 0;
      }
      name = function.FunctionName();
      if (name == "count_star") {
        name = "count";
      } else if (name == "trim") {
        name = "btrim";
      }
      return 2;
    }
    case ExpressionClass::CAST: {
      auto& cast = downCast<CastExpression>(expr);
      int strength = FigureColnameInternal(cast.Child(), name);
      if (strength <= 1) {
        name = ColumnNameOfType(cast.TargetType());
        return 1;
      }
      return strength;
    }
    case ExpressionClass::COLLATE: {
      auto& collate = downCast<CollateExpression>(expr);
      return FigureColnameInternal(collate.Child(), name);
    }
    case ExpressionClass::CASE: {
      auto& case_expr = downCast<CaseExpression>(expr);
      int strength = FigureColnameInternal(case_expr.Else(), name);
      if (strength <= 1) {
        name = "case";
        return 1;
      }
      return strength;
    }
    case ExpressionClass::SUBQUERY: {
      // PG: T_SubLink
      auto& subquery = downCast<SubqueryExpression>(expr);
      switch (subquery.GetSubqueryType()) {
        case SubqueryType::EXISTS:
        case SubqueryType::NOT_EXISTS:
          name = "exists";
          return 2;
        case SubqueryType::SCALAR:
          // PG: EXPR_SUBLINK -- get column name of the subquery's single target
          name = subquery.GetAlias().GetIdentifierName();
          if (name.empty() && subquery.Subquery() &&
              subquery.Subquery()->node &&
              subquery.Subquery()->node->type == QueryNodeType::SELECT_NODE) {
            auto& select = downCast<SelectNode>(*subquery.Subquery()->node);
            if (select.select_list.size() == 1) {
              auto& target = *select.select_list[0];
              name = target.GetAlias().GetIdentifierName();
              if (name.empty()) {
                FigureColnameInternal(target, name);
              }
            }
          }
          if (name.empty()) {
            name = BaseExpression::ANONYMOUS_COLUMN_NAME;
          }
          return 2;
        case SubqueryType::ARRAY:
          name = "array";
          return 2;
        // As with other operator-like nodes, these have no names
        default:
          return 0;
      }
    }
    case ExpressionClass::OPERATOR: {
      auto& op = downCast<OperatorExpression>(expr);
      switch (op.GetExpressionType()) {
        // PG: T_A_Expr AEXPR_NULLIF
        case ExpressionType::OPERATOR_NULLIF:
          name = "nullif";
          return 2;
        // PG: T_CoalesceExpr
        case ExpressionType::OPERATOR_COALESCE:
          name = "coalesce";
          return 2;
        // PG: T_GroupingFunc
        case ExpressionType::GROUPING_FUNCTION:
          name = "grouping";
          return 2;
        // PG: T_A_ArrayExpr
        case ExpressionType::ARRAY_CONSTRUCTOR:
          name = "array";
          return 2;
        // PG: A_Indirection with only subscripts (no field names) -> recurse
        // into the source expression.  Matches PG's FigureColnameInternal
        // which uses the last string field name (if any) or falls back to
        // the source expression's name.
        case ExpressionType::ARRAY_EXTRACT:
        case ExpressionType::ARRAY_SLICE:
          if (!op.GetChildren().empty()) {
            return FigureColnameInternal(*op.GetChildren()[0], name);
          }
          return 0;
        // PG: T_A_Indirection -- find last field name
        case ExpressionType::STRUCT_EXTRACT:
          if (op.GetChildren().size() == 2 &&
              op.GetChildren()[1]->GetExpressionClass() ==
                ExpressionClass::CONSTANT) {
            auto& literal =
              downCast<ConstantExpression>(*op.GetChildren()[1]).GetLiteral();
            if (literal.kind == LiteralKind::STRING) {
              name = literal.text;
              return 2;
            }
          }
          return FigureColnameInternal(*op.GetChildren()[0], name);
        default:
          return 0;
      }
    }
    case ExpressionClass::WINDOW: {
      auto& window = downCast<WindowExpression>(expr);
      name = window.FunctionName();
      return 2;
    }
    default:
      return 0;
  }
}

Identifier BaseExpression::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return Identifier(ToString());
  }
#endif
  return !alias.empty() ? alias : Identifier(ToString());
}

// PG-compatible target-list column naming (FigureColname in parse_target.c).
// Used when computing SELECT and RETURNING result column headers.
std::string BaseExpression::GetColumnName() const {
  if (!GetAlias().empty()) {
    return GetAlias().GetIdentifierName();
  }
  std::string name;
  if (FigureColnameInternal(*this, name) > 0) {
    return name;
  }
  return ANONYMOUS_COLUMN_NAME;
}

bool BaseExpression::Equals(const BaseExpression& other) const {
  if (expression_class != other.expression_class || type != other.type) {
    return false;
  }
  return true;
}

void BaseExpression::Verify() const {}

}  // namespace duckdb
