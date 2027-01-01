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

#include "server/parser/info/bound_pragma.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

//! LogicalPragma represents a simple logical operator that only passes on the
//! parse info
class LogicalPragma : public LogicalOperator {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_PRAGMA;

 public:
  explicit LogicalPragma(std::unique_ptr<BoundPragmaInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_PRAGMA),
      info(std::move(info_p)) {}

  std::unique_ptr<BoundPragmaInfo> info;

 public:
  idx_t EstimateCardinality(ClientContext& context) override { return 1; }
  bool SupportSerialization() const final { return false; }

 protected:
  void ResolveTypes() override { types.emplace_back(LogicalType::BOOLEAN); }
};

}  // namespace duckdb
