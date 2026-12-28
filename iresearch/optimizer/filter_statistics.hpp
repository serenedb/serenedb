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

#include "iresearch/common/common.hpp"

namespace duckdb {

class LogicalOperator;
class Optimizer;

class FilterStatisticsOptimizer {
 public:
  FilterStatisticsOptimizer(Optimizer& optimizer, bool compares_lookup);

  static bool ComparesLookup(const LogicalOperator& op);
  void Optimize(std::unique_ptr<LogicalOperator>& plan);
  void UnwrapJoinConditions(LogicalOperator& op);

 private:
  Optimizer& optimizer;
  const bool compares_lookup;
};

}  // namespace duckdb
