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

#include "iresearch/parser/expression/positional_reference_expression.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/hash.hpp"

namespace duckdb {

PositionalReferenceExpression::PositionalReferenceExpression()
  : ParsedExpression(ExpressionType::POSITIONAL_REFERENCE,
                     ExpressionClass::POSITIONAL_REFERENCE) {}

PositionalReferenceExpression::PositionalReferenceExpression(idx_t index)
  : ParsedExpression(ExpressionType::POSITIONAL_REFERENCE,
                     ExpressionClass::POSITIONAL_REFERENCE),
    index(index) {}

std::string PositionalReferenceExpression::ToString() const {
  return absl::StrCat("#", index);
}

}  // namespace duckdb
