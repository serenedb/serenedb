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

#include "server/execution/result/collector.hpp"
#include "server/session/result/lifetime.hpp"
#include "server/session/result/ordering.hpp"

namespace duckdb {

class BufferedData;
class ResultFormatLocalState;
class ResultUnit;

class ResultSinkGlobalState;
class ResultSinkLocalState;

//! The root operator of every chunk-producing plan.
class PhysicalResultSink : public PhysicalResultCollector {
 public:
  PhysicalResultSink(PhysicalPlan& physical_plan, PreparedStatementData& data,
                     ResultOrdering ordering)
    : PhysicalResultCollector(physical_plan, data), ordering(ordering) {}

  ResultOrdering ordering;

 public:
  std::unique_ptr<QueryResult> GetResult(GlobalSinkState& state) const override;
  //! Hand the sink the buffer created at submission. Called once, before
  //! execution starts
  void SetResultBuffer(std::shared_ptr<BufferedData> buffer);

  // Sink interface
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;
  SinkNextBatchType NextBatch(ExecutionContext& context,
                              OperatorSinkNextBatchInput& input) const override;
  SinkNextBatchType UpdateMinBatchIndex(
    ExecutionContext& context,
    OperatorSinkNextBatchInput& input) const override;

  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;

  OperatorPartitionInfo RequiredPartitionInfo() const override;
  bool ParallelSink() const override;
  bool SinkOrderDependent() const override { return !BatchOrdered(); }
  PipelineExternalInputSupport GetExternalInputSupport() const override;
  //! Always true: the buffer's lifetime, not the plan, decides whether
  //! producers drain or retain
  bool IsStreaming() const override;
  bool BuildsOwnResult() const override { return false; }

 private:
  bool BatchOrdered() const {
    return ordering == ResultOrdering::BATCH_INDEX_ORDERED;
  }
  //! The retention in effect: the buffer's own lifetime, settled by the
  //! consumer's first call
  ResultLifetime CurrentLifetime(ResultSinkGlobalState& gstate) const;
  bool DrainsByBatchIndex(ResultSinkGlobalState& gstate) const;
  ResultFormatLocalState& LocalFormatState(ResultSinkGlobalState& gstate,
                                           ResultSinkLocalState& lstate) const;
  //! Feeds the chunk into the format's unit under construction
  void AppendChunk(ResultSinkGlobalState& gstate, ResultSinkLocalState& lstate,
                   DataChunk& chunk) const;
  //! True when the producer parked holding the unit
  bool HandOver(ResultSinkGlobalState& gstate, ResultSinkLocalState& lstate,
                std::unique_ptr<ResultUnit> unit,
                const InterruptState& interrupt) const;
  //! Deliver every unit that has reached the format's cap. One append can
  //! finish several, so a re-invocation after a blocked hand-over continues
  //! from whatever the format still holds
  bool DrainFinishedUnits(ResultSinkGlobalState& gstate,
                          ResultSinkLocalState& lstate,
                          const InterruptState& interrupt) const;
  //! Deliver the finished units and the one under construction, so no unit
  //! spans two batch indexes
  bool FlushUnits(ResultSinkGlobalState& gstate, ResultSinkLocalState& lstate,
                  const InterruptState& interrupt) const;
  SinkResultType SinkDraining(ResultSinkGlobalState& gstate,
                              ResultSinkLocalState& lstate, DataChunk& chunk,
                              OperatorSinkInput& input) const;
  SinkResultType SinkRetained(ExecutionContext& context,
                              ResultSinkGlobalState& gstate,
                              ResultSinkLocalState& lstate,
                              DataChunk& chunk) const;
  SinkCombineResultType CombineDraining(ResultSinkGlobalState& gstate,
                                        ResultSinkLocalState& lstate) const;
  SinkCombineResultType CombineRetained(ClientContext& context,
                                        ResultSinkGlobalState& gstate,
                                        ResultSinkLocalState& lstate) const;

 private:
  //! The buffer created at submission, which also holds the retention decision
  std::shared_ptr<BufferedData> result_buffer;
};

}  // namespace duckdb
