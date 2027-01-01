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
#include "server/session/prepared_statement_data.hpp"

namespace duckdb {

class LogicalPrepare : public LogicalOperator {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_PREPARE;

 public:
  LogicalPrepare(Identifier name_p,
                 std::shared_ptr<PreparedStatementData> prepared,
                 std::unique_ptr<LogicalOperator> logical_plan)
    : LogicalOperator(LogicalOperatorType::LOGICAL_PREPARE),
      name(std::move(name_p)),
      prepared(std::move(prepared)) {
    if (logical_plan) {
      children.push_back(std::move(logical_plan));
    }
  }

  Identifier name;
  std::shared_ptr<PreparedStatementData> prepared;

 public:
  idx_t EstimateCardinality(ClientContext& context) override { return 1; }
  bool SupportSerialization() const final { return false; }

 protected:
  void ResolveTypes() override { types.emplace_back(LogicalType::BOOLEAN); }

  bool RequireOptimizer() const override {
    if (!prepared->properties.bound_all_parameters ||
        prepared->properties.always_require_rebind) {
      return false;
    }
    return children[0]->RequireOptimizer();
  }
};

}  // namespace duckdb
