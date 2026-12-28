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

#include "server/optimizer/rule.hpp"

namespace duckdb {

class Optimizer;

class RegexRangeFilter {
 public:
  RegexRangeFilter() {}
  //! Perform filter pushdown
  std::unique_ptr<LogicalOperator> Rewrite(std::unique_ptr<LogicalOperator> op);
};

}  // namespace duckdb
