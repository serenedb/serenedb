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

#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct DistinctClause {
  bool is_distinct;
  std::vector<std::unique_ptr<ParsedExpression>> distinct_targets;
};

}  // namespace duckdb
