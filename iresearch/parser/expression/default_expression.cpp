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

#include "iresearch/parser/expression/default_expression.hpp"

namespace duckdb {

DefaultExpression::DefaultExpression()
  : ParsedExpression(ExpressionType::VALUE_DEFAULT, ExpressionClass::DEFAULT) {}

std::string DefaultExpression::ToString() const { return "DEFAULT"; }

}  // namespace duckdb
