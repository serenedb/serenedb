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

#include "server/planner/operator/operator.hpp"

namespace duckdb {

class ClientContext;
class Optimizer;

class SamplingPushdown {
 public:
  explicit SamplingPushdown(ClientContext& context) : context(context) {}
  //! Optimize SYSTEM SAMPLING + SCAN to SAMPLE SCAN
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);

 private:
  ClientContext& context;
};

}  // namespace duckdb
