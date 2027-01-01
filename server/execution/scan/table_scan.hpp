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

#include "iresearch/types/column_index.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/execution/operator.hpp"
#include "server/execution/operator_states.hpp"
#include "server/execution/scan/execution_strategy.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/filter/set.hpp"
#include "server/planner/operator/extra_operator_info.hpp"
#include "server/session/profiler/metric_type.hpp"

namespace duckdb {

//! Represents a scan of a base table
class PhysicalTableScan : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::TABLE_SCAN;

 public:
  //! Table scan that immediately projects out filter columns that are unused in
  //! the remainder of the query plan
  PhysicalTableScan(PhysicalPlan& physical_plan, std::vector<LogicalType> types,
                    BoundTableFunction function,
                    std::unique_ptr<FunctionData> bind_data,
                    std::vector<LogicalType> returned_types,
                    std::vector<ColumnIndex> column_ids,
                    std::vector<idx_t> projection_ids,
                    std::vector<std::string> names,
                    std::unique_ptr<TableFilterSet> table_filters,
                    idx_t estimated_cardinality, ExtraOperatorInfo extra_info,
                    std::vector<Value> parameters,
                    virtual_column_map_t virtual_columns);

  //! The table function
  BoundTableFunction function;
  //! Bind data of the function
  std::unique_ptr<FunctionData> bind_data;
  //! The types of ALL columns that can be returned by the table function
  std::vector<LogicalType> returned_types;
  //! The column ids used within the table function
  std::vector<ColumnIndex> column_ids;
  //! The projected-out column ids
  std::vector<idx_t> projection_ids;
  //! The names of the columns
  std::vector<std::string> names;
  //! The table filters
  std::unique_ptr<TableFilterSet> table_filters;
  bool filters_implied_by_join = false;
  //! Currently stores info related to filters pushed down into MultiFileLists
  //! and sample rate pushed down into the table scan
  ExtraOperatorInfo extra_info;
  //! Parameters
  std::vector<Value> parameters;
  //! Contains a reference to dynamically generated table filters (through e.g.
  //! a join up in the tree)
  std::shared_ptr<DynamicTableFilterSet> dynamic_filters;
  std::shared_ptr<const sdb::catalog::RunScope> scope;
  optional_idx row_limit;
  //! Virtual columns
  virtual_column_map_t virtual_columns;

 public:
  std::string GetName() const override {
    return absl::AsciiStrToUpper(function.GetName().GetIdentifierName());
  }
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
  InsertionOrderPreservingMap<ExplainValue> ParamsToValue() const override;

 private:
  template<typename MAP>
  void AddScanParams(MAP& result) const;
  TableFunctionToStringInput MakeToStringInput() const;

 public:
  bool Equals(const PhysicalOperator& other) const override;

  OrderPreservationType SourceOrder() const override {
    return function.order_preservation_type;
  }

 public:
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context,
    const OperatorPartitionInfo& partition_info) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;
  void LocalSourceFinished(ExecutionContext& context, GlobalSourceState& gstate,
                           LocalSourceState& lstate) const override;
  OperatorPartitionData GetPartitionData(
    ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
    LocalSourceState& lstate,
    const OperatorPartitionInfo& partition_info) const override;

  bool IsSource() const override { return true; }
  bool ParallelSource() const override {
    return function.function || function.get_partition_data;
  }

  bool SupportsPartitioning(
    const OperatorPartitionInfo& partition_info) const override;

  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;

  void GetMetrics(ClientContext& context, GlobalSourceState& gstate_p,
                  LocalSourceState& lstate,
                  OperatorMetrics& operator_metrics) const;

 private:
  std::string GetFilterInfo(const TableFilterSet& filter_set) const;
};

}  // namespace duckdb
