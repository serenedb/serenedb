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

#include "iresearch/parser/expression/parameter_expression.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/hash.hpp"

namespace duckdb {

ParameterExpression::ParameterExpression()
  : ParsedExpression(ExpressionType::VALUE_PARAMETER,
                     ExpressionClass::PARAMETER) {}

std::string ParameterExpression::ToString() const {
  return absl::StrCat("$", identifier.GetIdentifierName());
}

}  // namespace duckdb
