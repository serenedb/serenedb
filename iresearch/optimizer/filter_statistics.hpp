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
  explicit FilterStatisticsOptimizer(Optimizer& optimizer);

  void Optimize(std::unique_ptr<LogicalOperator>& plan);

 private:
  bool HasMultiBindingFilter(const LogicalOperator& op) const;
  bool ContainsDelimJoin(const LogicalOperator& op) const;

 private:
  Optimizer& optimizer;
};

}  // namespace duckdb
