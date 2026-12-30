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

#include "iresearch/io/files/file_system.hpp"
#include "server/execution/copy/output_gate.hpp"
#include "server/execution/operator.hpp"
#include "server/formats/copy/temp_file.hpp"
#include "server/formats/multi_file/filename_pattern.hpp"
#include "server/function/copy_function.hpp"
#include "server/parser/info/copy.hpp"

namespace duckdb {

struct FixedRawBatchData;

class PhysicalBatchCopyToFile : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::BATCH_COPY_TO_FILE;

 public:
  PhysicalBatchCopyToFile(PhysicalPlan& physical_plan,
                          std::vector<LogicalType> types, CopyFunction function,
                          std::unique_ptr<FunctionData> bind_data,
                          idx_t estimated_cardinality);

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  CopyFunction function;
  std::unique_ptr<FunctionData> bind_data;
  std::string file_path;
  CopyFunctionReturnType return_type;
  bool write_empty_file;
  CopyTempFile temp_file;

  //! Fine-grained control over writes
  optional_idx batch_size;
  optional_idx batch_size_bytes;

 public:
  // Source interface
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return true; }

 public:
  // Sink interface
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;
  SinkNextBatchType NextBatch(ExecutionContext& context,
                              OperatorSinkNextBatchInput& input) const override;
  SinkNextBatchType UpdateMinBatchIndex(
    ExecutionContext& context,
    OperatorSinkNextBatchInput& input) const override;

  OperatorPartitionInfo RequiredPartitionInfo() const override;

  bool IsSink() const override { return true; }

  bool ParallelSink() const override { return true; }

  PipelineExternalInputSupport GetExternalInputSupport() const override {
    return PipelineExternalInputSupport::SUPPORTED;
  }

 public:
  void AddLocalBatch(ClientContext& context, GlobalSinkState& gstate,
                     LocalSinkState& state) const;
  void AddRawBatchData(ClientContext& context, GlobalSinkState& gstate_p,
                       idx_t batch_index,
                       std::unique_ptr<FixedRawBatchData> collection) const;
  void RepartitionBatches(ClientContext& context, GlobalSinkState& gstate_p,
                          idx_t min_index, bool final = false) const;
  bool FlushBatchData(
    ClientContext& context, GlobalSinkState& gstate_p,
    optional_ptr<CopyOutputGate> gate,
    optional_ptr<const InterruptState> interrupt_state = nullptr) const;
  bool ExecuteTask(ClientContext& context, GlobalSinkState& gstate_p) const;
  void ExecuteTasks(ClientContext& context, GlobalSinkState& gstate_p) const;
  SinkFinalizeType FinalFlush(ClientContext& context,
                              GlobalSinkState& gstate_p) const;
};

}  // namespace duckdb
