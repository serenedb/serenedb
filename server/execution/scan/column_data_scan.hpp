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

#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/memory/optionally_owned_ptr.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/operator.hpp"

namespace duckdb {

//! The PhysicalColumnDataScan scans a ColumnDataCollection
class PhysicalColumnDataScan : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::INVALID;

 public:
  PhysicalColumnDataScan(PhysicalPlan& physical_plan,
                         std::vector<LogicalType> types,
                         PhysicalOperatorType op_type,
                         idx_t estimated_cardinality,
                         optionally_owned_ptr<ColumnDataCollection> collection);
  PhysicalColumnDataScan(PhysicalPlan& physical_plan,
                         std::vector<LogicalType> types,
                         PhysicalOperatorType op_type,
                         idx_t estimated_cardinality,
                         optionally_owned_ptr<ColumnDataCollection> collection,
                         std::vector<column_t> column_ids);

  PhysicalColumnDataScan(PhysicalPlan& physical_plan,
                         std::vector<LogicalType> types,
                         PhysicalOperatorType op_type,
                         idx_t estimated_cardinality, TableIndex cte_index);

  //! (optionally owned) column data collection to scan
  optionally_owned_ptr<ColumnDataCollection> collection;
  optional_ptr<PhysicalOperator> cte_source;
  //! Column ids scanned from the underlying collection
  std::vector<column_t> column_ids;

  TableIndex cte_index;

 public:
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context,
    const OperatorPartitionInfo& partition_info) const override;
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;
  OperatorPartitionData GetPartitionData(
    ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
    LocalSourceState& lstate,
    const OperatorPartitionInfo& partition_info) const override;

  bool IsSource() const override { return true; }
  bool SupportsPartitioning(
    const OperatorPartitionInfo& partition_info) const override;

  OrderPreservationType SourceOrder() const override {
    return cte_source ? cte_source->SourceOrder() : source_order;
  }

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
  bool ParallelSource() const override { return true; }

  OrderPreservationType source_order = OrderPreservationType::INSERTION_ORDER;
  idx_t most_rows_in_order = 0;

 public:
  void BuildPipelines(Pipeline& current, MetaPipeline& meta_pipeline) override;
};

}  // namespace duckdb
