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

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/parser/tree_delete.hpp"

namespace duckdb {

class LogicalOperator;
class Optimizer;

class FilterStatisticsOptimizer {
 public:
  FilterStatisticsOptimizer(Optimizer& optimizer, bool compares_lookup)
    : optimizer(optimizer), compares_lookup(compares_lookup) {}

  static bool ComparesLookup(const LogicalOperator& op);
  void Optimize(std::unique_ptr<LogicalOperator>& plan);
  void UnwrapJoinConditions(LogicalOperator& op);

 private:
  Optimizer& optimizer;
  const bool compares_lookup;
};

}  // namespace duckdb
