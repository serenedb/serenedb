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

#pragma once

#include <memory>
#include <vector>

#include "server/parser/parsed_expression.hpp"

namespace duckdb {

struct OnConflictExpressionTarget {
  std::vector<std::unique_ptr<ParsedExpression>> target;
  Identifier constraint;
  std::unique_ptr<ParsedExpression> condition;
};

}  // namespace duckdb
