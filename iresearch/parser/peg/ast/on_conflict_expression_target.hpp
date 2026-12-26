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

#pragma once

#include <memory>
#include <vector>

#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct OnConflictExpressionTarget {
  std::vector<std::unique_ptr<ParsedExpression>> target;
  std::unique_ptr<ParsedExpression> condition;
};

}  // namespace duckdb
