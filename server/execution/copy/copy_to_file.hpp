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

#include <absl/functional/function_ref.h>

#include "iresearch/io/files/file_system.hpp"
#include "server/execution/operator.hpp"
#include "server/formats/copy/overwrite_mode.hpp"
#include "server/formats/multi_file/filename_pattern.hpp"
#include "server/function/copy_function.hpp"
#include "server/parser/info/copy.hpp"

namespace duckdb {

struct FileStateHandle;
struct BoundOrderByNode;

struct CopyToFileInfo {
  explicit CopyToFileInfo(std::string file_path_p)
    : file_path(std::move(file_path_p)) {}

  std::string file_path;
  std::unique_ptr<CopyFunctionFileStatistics> file_stats;
  Value partition_keys;
};

//! Copy the contents of a query into a table
class PhysicalCopyToFile : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::COPY_TO_FILE;

 public:
  PhysicalCopyToFile(PhysicalPlan& physical_plan,
                     std::vector<LogicalType> types, CopyFunction function,
                     std::unique_ptr<FunctionData> bind_data,
                     idx_t estimated_cardinality);
  ~PhysicalCopyToFile() override;

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

 public:
  static std::string GetTrimmedPath(ClientContext& context,
                                    const std::string& file_path);
  static void MoveTmpFile(ClientContext& context,
                          const std::string& tmp_file_path);
  static std::string GetNonTmpFile(ClientContext& context,
                                   const std::string& tmp_file_path);
  static void ReturnStatistics(DataChunk& chunk,
                               CopyToFileInfo& written_file_info);

  bool Rotate() const {
    return file_size_bytes.IsValid() || batches_per_file.IsValid();
  }
  bool EndsBatch(const CopyFunctionBatchAnalyzer& batch) const;
  bool DirectSink() const;

  void PrepareAndFlushBatch(
    ClientContext& context, GlobalSinkState& gstate_p,
    FileStateHandle& file_state,
    absl::FunctionRef<void(FileStateHandle&)> create_file_state_fun,
    std::unique_ptr<ColumnDataCollection> batch) const;
  std::pair<const CopyFunctionBatchAnalyzer, std::unique_ptr<PreparedBatchData>>
  PrepareBatch(ClientContext& context, GlobalSinkState& gstate_p,
               FileStateHandle& file_state,
               absl::FunctionRef<void(FileStateHandle&)> create_file_state_fun,
               std::unique_ptr<ColumnDataCollection> batch) const;
  void FlushBatch(
    ClientContext& context, GlobalSinkState& gstate_p,
    FileStateHandle& file_state,
    absl::FunctionRef<void(FileStateHandle&)> create_file_state_fun,
    const CopyFunctionBatchAnalyzer& batch_analyzer,
    std::unique_ptr<PreparedBatchData> prepared_batch) const;

 public:
  //===--------------------------------------------------------------------===//
  // Sink Interface
  //===--------------------------------------------------------------------===//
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

  bool IsSink() const override { return true; }

  bool SinkOrderDependent() const override { return true; }

  bool ParallelSink() const override {
    return per_thread_output || partition_output || parallel;
  }

  OperatorPartitionInfo RequiredPartitionInfo() const override {
    return {false, batch_size.IsValid() ? batch_size
                                        : optional_idx(DEFAULT_ROW_GROUP_SIZE)};
  }

 public:
  //===--------------------------------------------------------------------===//
  // Source Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return true; }

 public:
  //! Function and associated bind data
  CopyFunction function;
  std::unique_ptr<FunctionData> bind_data;

  //! Names and types going into the file(s)
  std::vector<Identifier> names;
  std::vector<LogicalType> expected_types;

  //! Where to write the file
  std::string file_path;
  //! Pattern to use for the file names
  FilenamePattern filename_pattern;
  //! File extension, e.g., "parquet"
  std::string file_extension;

  //! Fine-grained control over writes
  optional_idx batch_size;
  optional_idx batch_size_bytes;
  optional_idx batches_per_file;
  optional_idx file_size_bytes;

  //! Whether we can write in parallel
  bool parallel{false};
  //! Whether each threads creates their own output file
  bool per_thread_output;
  //! Whether to write to a temp file before writing to the file at "file_path"
  bool use_tmp_file;
  //! What to do when the "file_path" conflicts with an existing file
  CopyOverwriteMode overwrite_mode;
  //! What to return, e.g., number of written rows
  CopyFunctionReturnType return_type;
  //! Whether to write an empty file if there was no data
  bool write_empty_file;

  //! Partitioning-related
  std::vector<idx_t> partition_columns;
  bool partition_output;
  bool write_partition_columns;
  bool hive_file_pattern;
  //! Directory (relative to file_path) of a partition's files, replacing the
  //! hive layout if set. Evaluated per partition over a single row holding the
  //! partition values, in partition_columns order.
  std::unique_ptr<Expression> partition_path_expression;

  //! If the data should be sorted
  std::vector<BoundOrderByNode> order_columns;
};

}  // namespace duckdb
