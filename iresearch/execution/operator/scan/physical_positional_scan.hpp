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

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/planner/table_filter.hpp"

namespace duckdb {

//! Represents a scan of a base table
class PhysicalPositionalScan : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::POSITIONAL_SCAN;

 public:
  //! Regular Table Scan
  PhysicalPositionalScan(PhysicalPlan& physical_plan,
                         std::vector<LogicalType> types, PhysicalOperator& left,
                         PhysicalOperator& right);

  //! The child table functions
  std::vector<std::reference_wrapper<PhysicalOperator>> child_tables;

 public:
  bool Equals(const PhysicalOperator& other) const override;
  std::vector<std::reference_wrapper<const PhysicalOperator>> GetChildren()
    const override;

 public:
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;

  bool IsSource() const override { return true; }
};

}  // namespace duckdb
