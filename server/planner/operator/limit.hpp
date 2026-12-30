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
#include "server/planner/result_modifier.hpp"

namespace duckdb {

//! LogicalLimit represents a LIMIT clause
class LogicalLimit : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_LIMIT;

 public:
  LogicalLimit(BoundLimitNode limit_val, BoundLimitNode offset_val)
    : LogicalOperator(LogicalOperatorType::LOGICAL_LIMIT),
      limit_val(std::move(limit_val)),
      offset_val(std::move(offset_val)) {}

  BoundLimitNode limit_val;
  BoundLimitNode offset_val;
  //! SQL offset before row group pruning removed rows from the scan.
  optional_idx unpruned_offset;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GetDerivedColumnBindings();
  }
  idx_t EstimateCardinality(ClientContext& context) override;
  optional_idx TotalRows() const;

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

 protected:
  void ResolveTypes() override { types = children[0]->types; }
  optional_ptr<LogicalOperator> GetBindingChild() override {
    return children[0].get();
  }
};

}  // namespace duckdb
