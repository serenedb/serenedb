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

#include "server/parser/expression/subquery.hpp"

#include <absl/strings/str_cat.h>

#include <limits>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/positional_reference.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/tableref/subquery.hpp"

namespace duckdb {

std::unique_ptr<SubqueryExpression> SubqueryExpression::Scalar(
  std::unique_ptr<QueryNode> node) {
  auto result = std::make_unique<SubqueryExpression>();
  result->subquery_type = SubqueryType::SCALAR;
  result->subquery = std::make_unique<SelectStatement>(std::move(node));
  return result;
}

std::string SubqueryExpression::ToString() const {
  switch (subquery_type) {
    case SubqueryType::ANY:
      return absl::StrCat("(", child->ToString(), " ",
                          ExpressionTypeToOperator(comparison_type), " ANY(",
                          subquery->ToString(), "))");
    case SubqueryType::EXISTS:
      return absl::StrCat("EXISTS(", subquery->ToString(), ")");
    case SubqueryType::NOT_EXISTS:
      return absl::StrCat("NOT EXISTS(", subquery->ToString(), ")");
    case SubqueryType::SCALAR:
      return absl::StrCat("(", subquery->ToString(), ")");
    case SubqueryType::ARRAY:
      return absl::StrCat("ARRAY(", subquery->ToString(), ")");
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unrecognized type for subquery"));
  }
}

namespace {

void RemoveOrderQualification(std::unique_ptr<ParsedExpression>& expression) {
  ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
    *expression, [](ColumnRefExpression& column) {
      column.DropParts(column.ColumnNames().size() - 1);
    });
}

}  // namespace

std::unique_ptr<SubqueryExpression> SubqueryExpression::ArrayAsScalar() const {
  D_ASSERT(subquery_type == SubqueryType::ARRAY);
  // "SELECT CASE WHEN ARRAY_AGG(col) IS NULL THEN [] ELSE ARRAY_AGG(col) END
  // FROM (...) tbl"
  auto rows = std::make_unique<SelectStatement>(subquery->node->Copy());
  std::unique_ptr<ParsedExpression> value;
  optional_ptr<SelectNode> select;
  if (rows->node->type == QueryNodeType::SELECT_NODE) {
    select = downCast<SelectNode>(*rows->node);
    if (select->select_list.size() != 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Subquery returns ", select->select_list.size(),
                              " columns - expected 1"),
                      CURSOR_POS(*this));
    }
    value = std::make_unique<PositionalReferenceExpression>(1ULL);
  } else {
    // a UNION or a CTE: the columns of its ORDER BY can't be added to it
    auto columns = std::make_unique<StarExpression>();
    columns->IsColumnsMutable() = true;
    value = std::move(columns);
  }
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(std::move(value));
  auto array =
    std::make_unique<FunctionExpression>("array_agg", std::move(arguments));
  optional_ptr<DistinctModifier> distinct;
  for (const auto& modifier : rows->node->modifiers) {
    if (modifier->type == ResultModifierType::DISTINCT_MODIFIER) {
      distinct = downCast<DistinctModifier>(*modifier);
    } else if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
      array->OrderByMutable() = downCast<OrderModifier>(modifier->Copy());
      break;
    }
  }
  if (array->OrderBy()) {
    if (select && distinct && distinct->distinct_on_targets.empty()) {
      // the sort columns below are not part of the DISTINCT
      distinct->distinct_on_targets.push_back(ConstantExpression::Integer(1));
    }
    idx_t sort_columns = 0;
    for (auto& order : array->OrderByMutable()->orders) {
      if (order.expression->GetExpressionType() ==
          ExpressionType::VALUE_CONSTANT) {
        // ORDER BY 1 becomes ORDER BY #1
        int64_t column;
        if (downCast<ConstantExpression>(*order.expression)
              .GetLiteral()
              .TryGetInt64(column)) {
          order.expression = std::make_unique<PositionalReferenceExpression>(
            column < 0 ? std::numeric_limits<idx_t>::max() : idx_t(column));
        }
      } else if (select) {
        Identifier alias(absl::StrCat("__array_internal_idx_", ++sort_columns));
        order.expression->SetAlias(alias);
        select->select_list.push_back(std::move(order.expression));
        order.expression =
          std::make_unique<ColumnRefExpression>(std::move(alias));
      } else {
        RemoveOrderQualification(order.expression);
      }
    }
  }

  CaseCheck empty;
  empty.when_expr = std::make_unique<OperatorExpression>(
    ExpressionType::OPERATOR_IS_NULL, array->Copy());
  empty.then_expr = std::make_unique<FunctionExpression>(
    "list_value", std::vector<std::unique_ptr<ParsedExpression>>{});
  auto result = std::make_unique<CaseExpression>();
  result->CaseChecksMutable().push_back(std::move(empty));
  result->ElseMutable() = std::move(array);
  auto node = std::make_unique<SelectNode>();
  node->select_list.push_back(std::move(result));
  node->from_table = std::make_unique<SubqueryRef>(std::move(rows));

  auto scalar = Scalar(std::move(node));
  scalar->CopyBase(*this);
  if (scalar->GetAlias().empty()) {
    scalar->SetAlias("array");
  }
  scalar->per_call = per_call;
  scalar->of_body = of_body;
  return scalar;
}

void SubqueryExpression::VerifyChild(const Deserializer& deserializer) const {
  deserializer.RequirePart("child",
                           child || subquery_type != SubqueryType::ANY);
}

}  // namespace duckdb
