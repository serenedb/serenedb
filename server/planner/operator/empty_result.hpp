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

//! LogicalEmptyResult returns an empty result. This is created by the optimizer
//! if it can reason that certain parts of the tree will always return an empty
//! result.
class LogicalEmptyResult : public LogicalOperator {
  LogicalEmptyResult()
    : LogicalOperator(LogicalOperatorType::LOGICAL_EMPTY_RESULT) {}

 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_EMPTY_RESULT;

 public:
  explicit LogicalEmptyResult(std::unique_ptr<LogicalOperator> op);
  LogicalEmptyResult(std::vector<LogicalType> return_types_p,
                     std::vector<ColumnBinding> bindings_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_EMPTY_RESULT),
      return_types(std::move(return_types_p)),
      bindings(std::move(bindings_p)) {}

  //! The set of return types of the empty result
  std::vector<LogicalType> return_types;
  //! The columns that would be bound at this location (if the subtree was not
  //! optimized away)
  std::vector<ColumnBinding> bindings;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override { return bindings; }
  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;
  idx_t EstimateCardinality(ClientContext& context) override { return 0; }

 protected:
  void ResolveTypes() override { this->types = return_types; }
};

}  // namespace duckdb
