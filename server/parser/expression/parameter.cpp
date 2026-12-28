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

#include "server/parser/expression/parameter.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/types/hash.hpp"
#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

ParameterExpression::ParameterExpression()
  : ParsedExpression(ExpressionType::VALUE_PARAMETER,
                     ExpressionClass::PARAMETER) {}

std::string ParameterExpression::ToString() const {
  return absl::StrCat("$", identifier.GetIdentifierName());
}

}  // namespace duckdb
