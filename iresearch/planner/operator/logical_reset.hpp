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

#include "iresearch/common/enums/set_scope.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class LogicalReset : public LogicalOperator {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_RESET;

 public:
  LogicalReset(Identifier name_p, SetScope scope_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_RESET),
      name(std::move(name_p)),
      scope(scope_p) {}

  Identifier name;
  SetScope scope;

 public:
  bool SupportSerialization() const final { return false; }

  idx_t EstimateCardinality(ClientContext& context) override;

 protected:
  void ResolveTypes() override { types.emplace_back(LogicalType::BOOLEAN); }
};

}  // namespace duckdb
