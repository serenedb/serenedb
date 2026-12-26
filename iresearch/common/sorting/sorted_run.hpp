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

#include "iresearch/common/types/row/tuple_data_states.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/physical_operator_states.hpp"

namespace duckdb {

class Sort;
class SortedRun;
class BufferManager;
class DataChunk;
class TupleDataCollection;
class TupleDataLayout;

class SortedRunScanState {
 public:
  SortedRunScanState(ClientContext& context, const Sort& sort);

 public:
  void Scan(const SortedRun& sorted_run, const Vector& sort_key_pointers,
            DataChunk& chunk);
  void Clear();

 private:
  template<SortKeyType sort_key_type>
  void TemplatedScan(const SortedRun& sorted_run,
                     const Vector& sort_key_pointers, DataChunk& chunk);

 private:
  const Sort& sort;
  ExpressionExecutor key_executor;
  DataChunk key;
  DataChunk decoded_key;
  TupleDataScanState payload_state;
  std::vector<char> key_buffer;
};

class SortedRun {
 public:
  SortedRun(ClientContext& context, const Sort& sort, bool is_index_sort);
  std::unique_ptr<SortedRun> CreateRunForMaterialization() const;
  ~SortedRun();

 public:
  //! Appends data to key/data collections
  void Sink(DataChunk& key, DataChunk& payload);
  //! Sorts the data (physically reorder data if external)
  void Finalize(bool external);
  //! Destroy data between these tuple indices
  void DestroyData(idx_t tuple_idx_begin, idx_t tuple_idx_end);
  //! Number of tuples
  idx_t Count() const;
  //! Size of this sorted run
  idx_t SizeInBytes() const;

 private:
  absl::Mutex merger_global_state_lock;
  std::unique_ptr<GlobalSourceState> merge_global_state;

 public:
  ClientContext& context;
  const Sort& sort;

  //! Key and payload collections (and associated append states)
  std::unique_ptr<TupleDataCollection> key_data;
  std::unique_ptr<TupleDataCollection> payload_data;
  TupleDataAppendState key_append_state;
  TupleDataAppendState payload_append_state;

  //! Whether this is an (approximate) index sort
  const bool is_index_sort;

  //! Whether this run has been finalized
  bool finalized;
};

}  // namespace duckdb
