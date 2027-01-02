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
#include "server/execution/operator.hpp"

namespace duckdb {

class ColumnDataCollection;
class Pipeline;
class PipelineBroadcastExchange;

enum class CTEExecutionMode : uint8_t {
  MATERIALIZED,
  STREAMING_FANOUT,
  HYBRID_FANOUT,
};
enum class CTEPipelineSelectionState : uint8_t {
  UNRESOLVED,
  RESOLVED,
};

class PhysicalCTEConsumerSource : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::INVALID;

 public:
  PhysicalCTEConsumerSource(PhysicalPlan& physical_plan,
                            std::vector<LogicalType> types,
                            idx_t estimated_cardinality, TableIndex cte_index,
                            std::shared_ptr<PipelineBroadcastExchange> exchange,
                            idx_t consumer_idx)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::CTE_SCAN,
                       std::move(types), estimated_cardinality),
      cte_index(cte_index),
      exchange(std::move(exchange)),
      consumer_idx(consumer_idx) {}

  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context,
    const OperatorPartitionInfo& partition_info) const override;
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;
  OperatorPartitionData GetPartitionData(
    ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
    LocalSourceState& lstate,
    const OperatorPartitionInfo& partition_info) const override;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;
  void SourceFinished(ClientContext& context,
                      GlobalSourceState& gstate) const override;
  void LocalSourceFinished(ExecutionContext& context, GlobalSourceState& gstate,
                           LocalSourceState& lstate) const override;
  bool SupportsPartitioning(
    const OperatorPartitionInfo& partition_info) const override;
  OrderPreservationType SourceOrder() const override;

  bool IsSource() const override { return true; }

  bool ParallelSource() const override;

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

 public:
  TableIndex cte_index;
  std::shared_ptr<PipelineBroadcastExchange> exchange;
  idx_t consumer_idx;
};

class PhysicalCTE : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::CTE;

 public:
  PhysicalCTE(PhysicalPlan& physical_plan, Identifier ctename,
              TableIndex table_index, std::vector<LogicalType> types,
              PhysicalOperator& top, PhysicalOperator& bottom,
              idx_t estimated_cardinality);

  std::vector<std::reference_wrapper<const PhysicalOperator>> cte_scans;

  std::shared_ptr<ColumnDataCollection> working_table;
  std::shared_ptr<PipelineBroadcastExchange> exchange;

  TableIndex table_index;
  Identifier ctename;
  bool cte_body_has_side_effects = false;
  CTEPipelineSelectionState pipeline_selection_state =
    CTEPipelineSelectionState::UNRESOLVED;
  OrderPreservationType order = OrderPreservationType::NO_ORDER;
  bool use_batch_index = false;
  bool parallel = true;
  bool conflicting_batch_sizes = false;
  optional_idx preferred_batch_size;

 public:
  // Sink interface
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;

  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;

  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  SinkNextBatchType NextBatch(ExecutionContext& context,
                              OperatorSinkNextBatchInput& input) const override;
  SinkNextBatchType UpdateMinBatchIndex(
    ExecutionContext& context,
    OperatorSinkNextBatchInput& input) const override;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;

  bool IsSink() const override { return true; }

  bool ParallelSink() const override { return parallel; }

  OperatorPartitionInfo RequiredPartitionInfo() const override {
    return use_batch_index
             ? OperatorPartitionInfo::BatchIndex(preferred_batch_size)
             : OperatorPartitionInfo::NoPartitionInfo();
  }

  bool SinkOrderDependent() const override {
    return order != OrderPreservationType::NO_ORDER;
  }

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  ProgressData GetSinkProgress(
    ClientContext& context, GlobalSinkState& gstate,
    const ProgressData source_progress) const override;

 public:
  void DropOrder();
  idx_t MostRowsInOrder() const;
  void BuildPipelines(Pipeline& current, MetaPipeline& meta_pipeline) override;
  void ClearStates() override;
  bool CanRegisterDirectConsumer(Pipeline& pipeline) const;
  void RegisterDirectConsumer(Pipeline& pipeline, idx_t consumer_idx);
  bool TryRegisterDirectConsumer(Pipeline& pipeline, idx_t consumer_idx);
  std::vector<std::reference_wrapper<Pipeline>> GetProducerPipelines() const;
  void SetPipelineSelectionResolved();
  bool ShouldUseBufferedConsumer(Pipeline& pipeline) const;
  void RegisterBufferedConsumer(Pipeline& pipeline, idx_t consumer_idx);
  void RegisterMaterializedConsumer(idx_t consumer_idx);
  void DemoteBufferedConsumer(idx_t consumer_idx);
  CTEExecutionMode GetExecutionMode() const;
  bool UseStreamingExchange() const {
    return GetExecutionMode() != CTEExecutionMode::MATERIALIZED;
  }

  std::vector<std::reference_wrapper<const PhysicalOperator>> GetSources()
    const override {
    return children[1].get().GetSources();
  }

 private:
  void RegisterBatchPreference(Pipeline& pipeline);
};

}  // namespace duckdb
