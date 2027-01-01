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

#include "server/parser/tree_delete.hpp"
#include "server/planner/column_binding_map.hpp"

namespace duckdb {

class BaseStatistics;
class LogicalOperator;
class Optimizer;

class ProjectionPlacementOptimizer {
 public:
  ProjectionPlacementOptimizer(
    Optimizer& optimizer_p,
    column_binding_map_t<std::unique_ptr<BaseStatistics>>& statistics_map_p)
    : optimizer(optimizer_p), statistics_map(statistics_map_p) {}

  void Optimize(std::unique_ptr<LogicalOperator>& plan);

 private:
  Optimizer& optimizer;
  column_binding_map_t<std::unique_ptr<BaseStatistics>>& statistics_map;
};

}  // namespace duckdb
