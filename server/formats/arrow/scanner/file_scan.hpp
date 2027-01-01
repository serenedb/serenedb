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

#include <absl/synchronization/mutex.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/execution/async_result.hpp"
#include "server/formats/arrow/ipc/file_stream_reader.hpp"
#include "server/formats/arrow/ipc/stream_factory.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/multi_file/table_function.hpp"

namespace duckdb::ext_arrow {

struct ArrowFileLocalState;

class ArrowFile {
 public:
  ArrowFile(ClientContext& context, const OpenFileInfo& file);

  std::shared_ptr<FileIPCStreamFactory> factory;
  ArrowSchemaWrapper schema_root;
  ArrowTableSchema arrow_table;
  Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;

  void InitializeScan(const TableFunctionInitInput& input);
  bool Claim(ArrowFileLocalState& lstate);
  void PrepareScan(ClientContext& context, ArrowFileLocalState& lstate);
  AsyncResult ScheduleIO(ArrowFileLocalState& lstate);
  void Scan(ClientContext& context, ArrowFileLocalState& lstate,
            optional_ptr<AdaptiveFilter> filter_order, DataChunk& chunk);
  void Lookup(ClientContext& context, ArrowFileLocalState& lstate,
              optional_ptr<AdaptiveFilter> filter_order,
              std::span<const int64_t> rows, std::span<idx_t> survivors,
              DataChunk& chunk);
  double Progress() const;

  const std::vector<std::string>& GetNames() const { return names; }
  const std::vector<LogicalType>& GetTypes() const { return types; }
  const std::string& GetFileName() const { return path; }
  idx_t EstimatedRowCount() const;
  idx_t ClaimCount() const;
  bool HasFooter() const { return !claims.empty(); }

 private:
  struct SharedBatch {
    absl::Mutex lock;
    std::shared_ptr<ArrowArrayWrapper> batch;
    idx_t taken = 0;
  };

  struct BlockRange {
    idx_t begin;
    idx_t end;
    idx_t part = 0;
    idx_t parts = 1;
    std::shared_ptr<SharedBatch> shared;
  };

  void PlanClaims(IPCFileStreamReader& reader, idx_t min_claim_bytes,
                  idx_t threads);
  void ReadBatchPart(ArrowFileLocalState& lstate, ArrowArray& out);
  bool StreamClaims() const {
    return stream_claims && !file_row_number.IsValid();
  }
  void InitializeScanData(ArrowFileLocalState& lstate,
                          std::shared_ptr<ArrowScanFactory> producer);
  static void ProjectColumns(const ArrowFileLocalState& lstate,
                             IPCFileStreamReader& reader);
  void OpenBlockReader(ArrowFileLocalState& lstate, bool read_columns);
  void LoadIndex(IPCFileStreamReader& reader);
  void StartScan(ClientContext& context, ArrowFileLocalState& lstate);
  static void FinishClaim(ArrowFileLocalState& lstate);
  const irs::TrackedVector<idx_t>& BatchStarts();
  void PrepareLookup(ClientContext& context, ArrowFileLocalState& lstate,
                     const DataChunk& chunk);
  idx_t LookupBatch(ArrowFileLocalState& lstate,
                    std::shared_ptr<ArrowArrayWrapper> batch, idx_t batch_start,
                    std::span<const int64_t> rows, idx_t begin, idx_t end,
                    std::span<idx_t> survivors, DataChunk& chunk, idx_t found);
  class BlockScanFactory;

  std::string path;
  std::vector<std::string> names;
  std::vector<LogicalType> types;
  std::vector<ColumnIndex> column_indexes;
  optional_ptr<TableFilterSet> filters;
  optional_ptr<const irs::containers::FlatHashMap<ProjectionIndex,
                                                  BaseFileReaderExpression>>
    expression_map;
  optional_idx file_row_number;
  std::shared_ptr<ArrowIpcDictionaries> dictionaries;
  absl::Mutex dictionary_lock;
  absl::Mutex reader_lock;
  irs::TrackedVector<ArrowIpcBlock> blocks;
  irs::TrackedVector<ArrowIpcBlock> dictionary_blocks;
  irs::TrackedVector<idx_t> block_lengths;
  AllocatedData footer_window;
  bool indexed_stream = false;
  bool stream_claims = false;
  bool stream_done = false;
  std::atomic<bool> taken{false};
  idx_t stream_threads = 1;
  irs::TrackedVector<BlockRange> claims;
  bool count_without_bodies = false;
  irs::TrackedVector<idx_t> batch_starts;
  absl::Mutex batch_starts_lock;
  idx_t file_size = 0;
  std::shared_ptr<std::atomic<idx_t>> progress_offset =
    std::make_shared<std::atomic<idx_t>>(0);
  std::atomic<idx_t> next_claim{0};
  absl::Mutex claim_lock;
};

struct ArrowFileLocalState : public LocalTableFunctionState {
  std::unique_ptr<IPCFileStreamReader> block_reader;
  bool block_reader_open = false;
  bool prepared = false;
  bool scan_started = false;
  bool claimed = false;
  bool claimed_externally = false;
  idx_t claim_index = 0;
  IPCFileStreamReader::StreamMessages stream_messages;
  optional_ptr<IPCFileStreamReader> count_reader;
  std::unique_ptr<IPCFileStreamReader> count_owned_reader;
  idx_t count_rows_left = 0;
  std::unique_ptr<ArrowScanFunctionData> local_arrow_function_data;
  std::unique_ptr<TableFunctionInitInput> init_input;
  TableFunctionFileInitInput file_input;
  std::unique_ptr<GlobalTableFunctionState> local_arrow_global_state;
  std::unique_ptr<LocalTableFunctionState> local_arrow_local_state;
  std::unique_ptr<TableFunctionInput> table_function_input;
  DataChunk scanned;
  irs::TrackedVector<ArrowIpcBlock> lookup_blocks;
  irs::TrackedVector<idx_t> lookup_ends;
  SelectionVector lookup_rows;
  DataChunk lookup_chunk;
  std::unique_ptr<IPCFileStreamReader> lookup_reader;
  std::shared_ptr<ArrowArrayWrapper> lookup_batch;
  idx_t lookup_batch_start = 0;
  idx_t lookup_batch_end = 0;
};

TableFunction ReadArrowSingleFileFunction();
TableFunctionMultiFileSettings ReadArrowMultiFileSettings();

}  // namespace duckdb::ext_arrow
