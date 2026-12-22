////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/thread_annotations.h>
#include <absl/container/btree_map.h>
#include <absl/synchronization/mutex.h>

#include <compare>
#include <cstdint>
#include <iresearch/common/optional_idx.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/execution/operator/persistent/batch_memory_manager.hpp>
#include <iresearch/execution/partition_info.hpp>
#include <iresearch/index/segment_writer.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parallel/interrupt.hpp>
#include <memory>
#include <span>
#include <vector>

#include "connector/search_sink_rows.h"
#include "search/writes.h"

namespace sdb::connector {

struct RowPlace {
  auto operator<=>(const RowPlace&) const = default;

  duckdb::idx_t batch = 0;
  duckdb::idx_t row = 0;
};

struct OrderedPiece {
  RowPlace place;
  SearchSinkWriter writer;
  std::span<const irs::WrittenSegment> flushed;
};

struct OrderedBatch {
  duckdb::optional_idx index;
  duckdb::idx_t rows = 0;
  uint64_t raw_bytes = 0;
  bool small = false;
  bool encodes = false;
  duckdb::DataChunk first;
  std::unique_ptr<duckdb::ColumnDataCollection> raw;
  duckdb::ColumnDataAppendState append;
  SearchSinkWriter encoder;
  OrderedPiece piece;
};

class OrderedSinkRows {
 public:
  OrderedSinkRows(duckdb::ClientContext& context, SearchSinkTable& table);

  [[nodiscard]] bool Blocks(duckdb::ClientContext& context, OrderedBatch& batch,
                            const duckdb::SourcePartitionInfo& info,
                            const duckdb::InterruptState& interrupt);
  void Append(duckdb::ClientContext& context, OrderedBatch& batch,
              duckdb::DataChunk& rows);
  void NextBatch(duckdb::ClientContext& context, OrderedBatch& batch,
                 const duckdb::SourcePartitionInfo& info);
  void UpdateMinimum(const duckdb::SourcePartitionInfo& info);
  void Combine(duckdb::ClientContext& context, OrderedBatch& batch,
               const duckdb::SourcePartitionInfo& info);
  void Finish(duckdb::ClientContext& context, search::Writes& writes);

 private:
  struct Part {
    std::shared_ptr<duckdb::DataChunk> few;
    std::shared_ptr<const duckdb::ColumnDataCollection> raw;
    irs::WrittenSegment encoded;
    duckdb::idx_t begin = 0;
    duckdb::idx_t end = 0;
    uint64_t bytes = 0;
    uint64_t weight = 0;
  };

  struct Run {
    RowPlace place;
    uint64_t bytes = 0;
    std::vector<Part> parts;
  };

  bool Keep(duckdb::ClientContext& context, OrderedBatch& batch,
            duckdb::DataChunk& rows);
  void StartEncoding(duckdb::ClientContext& context, OrderedBatch& batch);
  void WriteAlone(duckdb::ClientContext& context, OrderedBatch& batch);
  std::vector<Part> TakeRows(duckdb::ClientContext& context,
                             OrderedBatch& batch);
  void Publish(duckdb::ClientContext& context, OrderedBatch& batch);
  uint64_t Weight(const irs::WrittenSegment& encoded) const;

  void Advance(duckdb::idx_t minimum) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  Run TakeReady() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  std::vector<Run> CutRest();
  bool AddInline(duckdb::ClientContext& context, search::Writes& writes);
  bool WriteReady(duckdb::ClientContext& context, duckdb::idx_t minimum,
                  bool urgent);
  void Write(duckdb::ClientContext& context, Run&& run);
  void Close(OrderedPiece&& piece);
  void Release(uint64_t bytes);

  SearchSinkTable& _table;
  uint64_t _threads;
  uint64_t _least_bytes;
  uint64_t _piece_bytes;
  duckdb::idx_t _row_group_rows;
  bool _indexed;
  duckdb::BatchMemoryManager _memory;
  absl::Mutex _mutex;
  absl::btree_map<RowPlace, Part> _waiting ABSL_GUARDED_BY(_mutex);
  duckdb::idx_t _ready_end ABSL_GUARDED_BY(_mutex) = 0;
  uint64_t _ready_weight ABSL_GUARDED_BY(_mutex) = 0;
  uint64_t _waiting_weight ABSL_GUARDED_BY(_mutex) = 0;
  uint64_t _raw_parts ABSL_GUARDED_BY(_mutex) = 0;
  std::vector<OrderedPiece> _pieces ABSL_GUARDED_BY(_mutex);
};

}  // namespace sdb::connector
