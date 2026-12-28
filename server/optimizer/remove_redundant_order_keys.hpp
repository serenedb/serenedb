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

#include "server/planner/operator/operator.hpp"

namespace duckdb {

class RemoveRedundantOrderKeys {
 public:
  void Optimize(LogicalOperator& op);
};

}  // namespace duckdb
