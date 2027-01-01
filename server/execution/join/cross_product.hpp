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

#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/operator.hpp"

namespace duckdb {

//! PhysicalCrossProduct represents a cross product between two tables
class PhysicalCrossProduct : public CachingPhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::CROSS_PRODUCT;

 public:
  PhysicalCrossProduct(PhysicalPlan& physical_plan,
                       std::vector<LogicalType> types, PhysicalOperator& left,
                       PhysicalOperator& right, OrderPreservationType order,
                       idx_t estimated_cardinality);

  const OrderPreservationType order;

 public:
  // Operator Interface
  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const override;

  OrderPreservationType OperatorOrder() const override { return order; }
  bool ParallelOperator() const override { return true; }

 protected:
  OperatorResultType ExecuteInternal(ExecutionContext& context,
                                     DataChunk& input, DataChunk& chunk,
                                     GlobalOperatorState& gstate,
                                     OperatorState& state) const override;

 public:
  // Sink Interface
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;

  bool IsSink() const override { return true; }
  bool ParallelSink() const override { return true; }
  bool SinkOrderDependent() const override { return false; }

 public:
  void BuildPipelines(Pipeline& current, MetaPipeline& meta_pipeline) override;
  std::vector<std::reference_wrapper<const PhysicalOperator>> GetSources()
    const override {
    return children[0].get().GetSources();
  }
};

class CrossProductExecutor {
 public:
  explicit CrossProductExecutor(ColumnDataCollection& rhs);

  OperatorResultType Execute(const DataChunk& input, DataChunk& output);
  void Reset();

  // returns if the left side is scanned as a constant vector
  bool ScanLHS() { return scan_input_chunk; }

  // returns the position in the chunk of chunk scanned as a constant input
  // vector
  idx_t PositionInChunk() { return position_in_chunk; }

  idx_t ScanPosition() { return scan_state.current_row_index; }

 private:
  void Reset(const DataChunk& input, DataChunk& output);
  bool NextValue(const DataChunk& input, DataChunk& output);

 private:
  ColumnDataCollection& rhs;
  ColumnDataScanState scan_state;
  DataChunk scan_chunk;
  idx_t position_in_chunk;
  bool initialized;
  bool finished;
  bool scan_input_chunk;
};

}  // namespace duckdb
