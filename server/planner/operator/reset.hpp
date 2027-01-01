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

#include "iresearch/runtime/set_scope.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class LogicalReset : public LogicalOperator {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_RESET;

 public:
  LogicalReset(Identifier name_p, SetScope scope_p,
               std::string_view statement_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_RESET),
      scope(scope_p),
      name(std::move(name_p)),
      statement(statement_p) {}

  SetScope scope;
  Identifier name;
  std::string_view statement;

 public:
  bool SupportSerialization() const final { return false; }

  idx_t EstimateCardinality(ClientContext& context) override { return 1; }

 protected:
  void ResolveTypes() override { types.emplace_back(LogicalType::BOOLEAN); }
};

}  // namespace duckdb
