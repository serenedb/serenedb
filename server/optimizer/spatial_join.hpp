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

#include "server/optimizer/pass.hpp"

namespace duckdb {

struct SpatialJoinOptimizer {
  static void Optimize(OptimizerPassInput& input,
                       std::unique_ptr<LogicalOperator>& plan);
};

}  // namespace duckdb
