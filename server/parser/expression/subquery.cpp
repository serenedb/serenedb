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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"

namespace duckdb {

SubqueryExpression::SubqueryExpression()
  : ParsedExpression(ExpressionType::SUBQUERY, ExpressionClass::SUBQUERY),
    subquery_type(SubqueryType::INVALID),
    comparison_type(ExpressionType::INVALID) {}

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
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unrecognized type for subquery"));
  }
}

void SubqueryExpression::VerifyChild(const Deserializer& deserializer) const {
  deserializer.RequirePart("child",
                           child || subquery_type != SubqueryType::ANY);
}

}  // namespace duckdb
