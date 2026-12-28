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

#include "iresearch/parser/expression/lambdaref_expression.hpp"

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/types/hash.hpp"

namespace duckdb {

LambdaRefExpression::LambdaRefExpression(idx_t lambda_idx,
                                         Identifier column_name_p)
  : ParsedExpression(ExpressionType::LAMBDA_REF, ExpressionClass::LAMBDA_REF),
    lambda_idx(lambda_idx),
    column_name(std::move(column_name_p)) {
  alias = column_name;
}

bool LambdaRefExpression::IsScalar() const {
  throw InternalException(
    "lambda reference expressions are transient, IsScalar should never be "
    "called");
}

Identifier LambdaRefExpression::GetName() const { return column_name; }

void LambdaRefExpression::VerifyTransient(
  const Deserializer& deserializer) const {
  deserializer.ThrowInvalid("A lambda reference can't be deserialized");
}

std::string LambdaRefExpression::ToString() const {
  throw InternalException(
    "lambda reference expressions are transient, ToString should never be "
    "called");
}

}  // namespace duckdb
