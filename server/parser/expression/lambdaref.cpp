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

#include "server/parser/expression/lambdaref.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"

namespace duckdb {

LambdaRefExpression::LambdaRefExpression(idx_t lambda_idx,
                                         Identifier column_name_p)
  : ParsedExpression(ExpressionType::LAMBDA_REF, ExpressionClass::LAMBDA_REF),
    lambda_idx(lambda_idx),
    column_name(std::move(column_name_p)) {
  alias = column_name;
}

bool LambdaRefExpression::IsScalar() const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("lambda reference expressions are transient, "
                          "IsScalar should never be called"));
}

void LambdaRefExpression::VerifyTransient(
  const Deserializer& deserializer) const {
  deserializer.ThrowInvalid("A lambda reference can't be deserialized");
}

std::string LambdaRefExpression::ToString() const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("lambda reference expressions are transient, "
                          "ToString should never be called"));
}

std::unique_ptr<ParsedExpression> LambdaRefExpression::Copy() const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("lambda reference expressions are transient, "
                          "Copy should never be called"));
}

}  // namespace duckdb
