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

class LogicalExecute : public LogicalOperator {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_EXECUTE;

 public:
  explicit LogicalExecute(std::shared_ptr<PreparedStatementData> prepared_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_EXECUTE),
      prepared(std::move(prepared_p)) {
    D_ASSERT(prepared);
    types = prepared->types;
  }
  bool custom_plan = false;
  bool replaces_plan = false;
  std::shared_ptr<PreparedStatementData> prepared;
  std::shared_ptr<PreparedStatementEntry> statement;

 public:
  bool SupportSerialization() const final { return false; }

  bool RequireOptimizer() const override {
    return !children.empty() && children[0]->RequireOptimizer();
  }

 protected:
  void ResolveTypes() override { types = prepared->types; }
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GenerateColumnBindings(TableIndex(), types.size());
  }
};

}  // namespace duckdb
