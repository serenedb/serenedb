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

#include "server/parser/expression/default.hpp"

namespace duckdb {

DefaultExpression::DefaultExpression()
  : ParsedExpression(ExpressionType::VALUE_DEFAULT, ExpressionClass::DEFAULT) {}

std::string DefaultExpression::ToString() const { return "DEFAULT"; }

}  // namespace duckdb
