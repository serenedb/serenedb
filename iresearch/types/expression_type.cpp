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

#include <array>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {
namespace {

constexpr auto TYPE_NAMES = [] {
  std::array<std::string_view, std::numeric_limits<uint8_t>::max() + 1> names;
  for (const auto type : magic_enum::enum_values<ExpressionType>()) {
    auto& name = names[std::to_underlying(type)];
    name = magic_enum::enum_name(type);
    for (const std::string_view kind :
         {"OPERATOR_", "COMPARE_", "CONJUNCTION_", "VALUE_", "WINDOW_"}) {
      if (name.starts_with(kind)) {
        name.remove_prefix(kind.size());
        break;
      }
    }
  }
  names[std::to_underlying(ExpressionType::GROUPING_FUNCTION)] = "GROUPING";
  return names;
}();

}  // namespace

std::string_view ExpressionTypeToString(ExpressionType type) {
  return TYPE_NAMES[std::to_underlying(type)];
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

void ThrowUnsupportedComparison(ExpressionType type) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Unsupported comparison type ", magic_enum::enum_name(type)));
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
