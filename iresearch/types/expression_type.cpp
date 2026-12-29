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

#include "iresearch/types/expression_type.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

std::string_view ExpressionTypeToString(ExpressionType type) {
  switch (type) {
    case ExpressionType::OPERATOR_CAST:
      return "CAST";
    case ExpressionType::OPERATOR_NOT:
      return "NOT";
    case ExpressionType::OPERATOR_IS_NULL:
      return "IS_NULL";
    case ExpressionType::OPERATOR_IS_NOT_NULL:
      return "IS_NOT_NULL";
    case ExpressionType::OPERATOR_UNPACK:
      return "UNPACK";
    case ExpressionType::COMPARE_EQUAL:
      return "EQUAL";
    case ExpressionType::COMPARE_NOTEQUAL:
      return "NOTEQUAL";
    case ExpressionType::COMPARE_LESSTHAN:
      return "LESSTHAN";
    case ExpressionType::COMPARE_GREATERTHAN:
      return "GREATERTHAN";
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return "LESSTHANOREQUALTO";
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return "GREATERTHANOREQUALTO";
    case ExpressionType::COMPARE_IN:
      return "IN";
    case ExpressionType::COMPARE_DISTINCT_FROM:
      return "DISTINCT_FROM";
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      return "NOT_DISTINCT_FROM";
    case ExpressionType::CONJUNCTION_AND:
      return "AND";
    case ExpressionType::CONJUNCTION_OR:
      return "OR";
    case ExpressionType::VALUE_CONSTANT:
      return "CONSTANT";
    case ExpressionType::VALUE_PARAMETER:
      return "PARAMETER";
    case ExpressionType::VALUE_TUPLE:
      return "TUPLE";
    case ExpressionType::VALUE_TUPLE_ADDRESS:
      return "TUPLE_ADDRESS";
    case ExpressionType::VALUE_NULL:
      return "NULL";
    case ExpressionType::VALUE_VECTOR:
      return "VECTOR";
    case ExpressionType::VALUE_SCALAR:
      return "SCALAR";
    case ExpressionType::AGGREGATE:
      return "AGGREGATE";
    case ExpressionType::WINDOW_AGGREGATE:
      return "WINDOW_AGGREGATE";
    case ExpressionType::WINDOW_FUNCTION:
      return "WINDOW_FUNCTION";
    case ExpressionType::WINDOW_RANK:
      return "RANK";
    case ExpressionType::WINDOW_RANK_DENSE:
      return "RANK_DENSE";
    case ExpressionType::WINDOW_PERCENT_RANK:
      return "PERCENT_RANK";
    case ExpressionType::WINDOW_ROW_NUMBER:
      return "ROW_NUMBER";
    case ExpressionType::WINDOW_FIRST_VALUE:
      return "FIRST_VALUE";
    case ExpressionType::WINDOW_LAST_VALUE:
      return "LAST_VALUE";
    case ExpressionType::WINDOW_NTH_VALUE:
      return "NTH_VALUE";
    case ExpressionType::WINDOW_CUME_DIST:
      return "CUME_DIST";
    case ExpressionType::WINDOW_LEAD:
      return "LEAD";
    case ExpressionType::WINDOW_LAG:
      return "LAG";
    case ExpressionType::WINDOW_NTILE:
      return "NTILE";
    case ExpressionType::WINDOW_FILL:
      return "FILL";
    case ExpressionType::FUNCTION:
      return "FUNCTION";
    case ExpressionType::CASE_EXPR:
      return "CASE";
    case ExpressionType::OPERATOR_NULLIF:
      return "NULLIF";
    case ExpressionType::OPERATOR_COALESCE:
      return "COALESCE";
    case ExpressionType::OPERATOR_TRY:
      return "TRY";
    case ExpressionType::ARRAY_OPERATOR:
      return "ARRAY_OPERATOR";
    case ExpressionType::ARRAY_EXTRACT:
      return "ARRAY_EXTRACT";
    case ExpressionType::ARRAY_SLICE:
      return "ARRAY_SLICE";
    case ExpressionType::STRUCT_EXTRACT:
      return "STRUCT_EXTRACT";
    case ExpressionType::SUBQUERY:
      return "SUBQUERY";
    case ExpressionType::STAR:
      return "STAR";
    case ExpressionType::PLACEHOLDER:
      return "PLACEHOLDER";
    case ExpressionType::COLUMN_REF:
      return "COLUMN_REF";
    case ExpressionType::LAMBDA_REF:
      return "LAMBDA_REF";
    case ExpressionType::FUNCTION_REF:
      return "FUNCTION_REF";
    case ExpressionType::TABLE_REF:
      return "TABLE_REF";
    case ExpressionType::CAST:
      return "CAST";
    case ExpressionType::COMPARE_NOT_IN:
      return "COMPARE_NOT_IN";
    case ExpressionType::COMPARE_BETWEEN:
      return "COMPARE_BETWEEN";
    case ExpressionType::COMPARE_NOT_BETWEEN:
      return "COMPARE_NOT_BETWEEN";
    case ExpressionType::VALUE_DEFAULT:
      return "VALUE_DEFAULT";
    case ExpressionType::ALTERNATION:
      return "ALTERNATION";
    case ExpressionType::CONCATENATION:
      return "CONCATENATION";
    case ExpressionType::QUANTIFIER:
      return "QUANTIFIER";
    case ExpressionType::ANCHOR:
      return "ANCHOR";
    case ExpressionType::BOUND_REF:
      return "BOUND_REF";
    case ExpressionType::BOUND_COLUMN_REF:
      return "BOUND_COLUMN_REF";
    case ExpressionType::BOUND_FUNCTION:
      return "BOUND_FUNCTION";
    case ExpressionType::BOUND_AGGREGATE:
      return "BOUND_AGGREGATE";
    case ExpressionType::GROUPING_FUNCTION:
      return "GROUPING";
    case ExpressionType::ARRAY_CONSTRUCTOR:
      return "ARRAY_CONSTRUCTOR";
    case ExpressionType::TABLE_STAR:
      return "TABLE_STAR";
    case ExpressionType::BOUND_UNNEST:
      return "BOUND_UNNEST";
    case ExpressionType::COLLATE:
      return "COLLATE";
    case ExpressionType::POSITIONAL_REFERENCE:
      return "POSITIONAL_REFERENCE";
    case ExpressionType::BOUND_LAMBDA_REF:
      return "BOUND_LAMBDA_REF";
    case ExpressionType::LAMBDA:
      return "LAMBDA";
    case ExpressionType::ARROW:
      return "ARROW";
    case ExpressionType::TYPE:
      return "TYPE";
    case ExpressionType::BOUND_EXPANDED:
      return "BOUND_EXPANDED";
    case ExpressionType::INVALID:
      break;
  }
  return "INVALID";
}

std::string_view ExpressionTypeToOperator(ExpressionType type) {
  switch (type) {
    case ExpressionType::COMPARE_EQUAL:
      return "=";
    case ExpressionType::COMPARE_NOTEQUAL:
      return "!=";
    case ExpressionType::COMPARE_LESSTHAN:
      return "<";
    case ExpressionType::COMPARE_GREATERTHAN:
      return ">";
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return "<=";
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return ">=";
    case ExpressionType::COMPARE_DISTINCT_FROM:
      return "IS DISTINCT FROM";
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      return "IS NOT DISTINCT FROM";
    case ExpressionType::CONJUNCTION_AND:
      return "AND";
    case ExpressionType::CONJUNCTION_OR:
      return "OR";
    default:
      return "";
  }
}

ExpressionType NegateComparisonExpression(ExpressionType type) {
  ExpressionType negated_type = ExpressionType::INVALID;
  switch (type) {
    case ExpressionType::COMPARE_EQUAL:
      negated_type = ExpressionType::COMPARE_NOTEQUAL;
      break;
    case ExpressionType::COMPARE_NOTEQUAL:
      negated_type = ExpressionType::COMPARE_EQUAL;
      break;
    case ExpressionType::COMPARE_LESSTHAN:
      negated_type = ExpressionType::COMPARE_GREATERTHANOREQUALTO;
      break;
    case ExpressionType::COMPARE_GREATERTHAN:
      negated_type = ExpressionType::COMPARE_LESSTHANOREQUALTO;
      break;
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      negated_type = ExpressionType::COMPARE_GREATERTHAN;
      break;
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      negated_type = ExpressionType::COMPARE_LESSTHAN;
      break;
    case ExpressionType::COMPARE_DISTINCT_FROM:
      negated_type = ExpressionType::COMPARE_NOT_DISTINCT_FROM;
      break;
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      negated_type = ExpressionType::COMPARE_DISTINCT_FROM;
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported comparison type in negation"));
  }
  return negated_type;
}

ExpressionType FlipComparisonExpression(ExpressionType type) {
  ExpressionType flipped_type = ExpressionType::INVALID;
  switch (type) {
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
    case ExpressionType::COMPARE_DISTINCT_FROM:
    case ExpressionType::COMPARE_NOTEQUAL:
    case ExpressionType::COMPARE_EQUAL:
      flipped_type = type;
      break;
    case ExpressionType::COMPARE_LESSTHAN:
      flipped_type = ExpressionType::COMPARE_GREATERTHAN;
      break;
    case ExpressionType::COMPARE_GREATERTHAN:
      flipped_type = ExpressionType::COMPARE_LESSTHAN;
      break;
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      flipped_type = ExpressionType::COMPARE_GREATERTHANOREQUALTO;
      break;
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      flipped_type = ExpressionType::COMPARE_LESSTHANOREQUALTO;
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported comparison type in flip"));
  }
  return flipped_type;
}

ExpressionType OperatorToExpressionType(std::string_view op) {
  if (op == "=" || op == "==") {
    return ExpressionType::COMPARE_EQUAL;
  } else if (op == "!=" || op == "<>") {
    return ExpressionType::COMPARE_NOTEQUAL;
  } else if (op == "<") {
    return ExpressionType::COMPARE_LESSTHAN;
  } else if (op == ">") {
    return ExpressionType::COMPARE_GREATERTHAN;
  } else if (op == "<=") {
    return ExpressionType::COMPARE_LESSTHANOREQUALTO;
  } else if (op == ">=") {
    return ExpressionType::COMPARE_GREATERTHANOREQUALTO;
  }
  return ExpressionType::INVALID;
}

}  // namespace duckdb
