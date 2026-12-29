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

#include "server/execution/operator.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

class PhysicalLookupJoin : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::LOOKUP_JOIN;

 public:
  PhysicalLookupJoin(PhysicalPlan& physical_plan,
                     std::vector<LogicalType> types, PhysicalOperator& ids,
                     PhysicalTableScan& source, TableFunction lookup,
                     std::vector<idx_t> row_id_columns,
                     std::vector<std::string> key_names, bool ordered,
                     idx_t estimated_cardinality);

  TableFunction lookup;
  std::vector<idx_t> row_id_columns;
  std::vector<std::string> key_names;
  std::vector<idx_t> output_columns;
  const bool ordered;

 public:
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return true; }
  OrderPreservationType SourceOrder() const override {
    return OrderPreservationType::FIXED_ORDER;
  }

 public:
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;

  bool IsSink() const override { return true; }
  bool ParallelSink() const override { return !ordered; }
  bool SinkOrderDependent() const override { return ordered; }

  void FetchBatches(ExecutionContext& context, GlobalSinkState& sink) const;
  void FetchColumns(ExecutionContext& context, GlobalSinkState& sink) const;

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  void BuildPipelines(Pipeline& current, MetaPipeline& meta_pipeline) override;
  std::vector<std::reference_wrapper<const PhysicalOperator>> GetSources()
    const override;

 private:
  const PhysicalTableScan& Source() const;
  void SplitColumns(ClientContext& context, GlobalSinkState& sink) const;
};

}  // namespace duckdb
