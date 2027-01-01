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
#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/collection/column_data_allocator.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/collection/column_data_consumer.hpp"
#include "server/execution/collection/column_data_scan_states.hpp"

namespace duckdb {

class ProbeSpill {
 public:
  struct Partition {
    std::unique_ptr<ColumnDataCollection> rows;
    ColumnDataAppendState append_state;
    DataChunk buffer;
  };

  struct Local {
    std::vector<Partition> partitions;
    std::vector<uint16_t> counts;
    DataChunk chunk;
    DataChunk slice;
  };

  ProbeSpill(ClientContext& context, const std::vector<LogicalType>& types,
             idx_t radix_bits);

  Local& RegisterThread();
  void Append(Local& local, DataChunk& rows, const Vector& hashes,
              const SelectionVector& sel, idx_t count) const;
  void Finalize();

  void PrepareNextProbe(const ValidityMask& current_partitions);
  ColumnDataConsumer& Consumer() { return *_consumer; }

 private:
  void AppendTo(Local& local, idx_t partition_idx, const SelectionVector& sel,
                idx_t count) const;

  ClientContext& _context;
  const std::vector<LogicalType>& _types;
  const idx_t _radix_bits;
  const idx_t _buffer_rows;
  std::vector<std::shared_ptr<ColumnDataAllocator>> _allocators;
  std::vector<std::unique_ptr<ColumnDataCollection>> _partitions;
  std::unique_ptr<ColumnDataCollection> _current;
  std::optional<ColumnDataConsumer> _consumer;
  absl::Mutex _mutex;
  std::vector<std::unique_ptr<Local>> _locals ABSL_GUARDED_BY(_mutex);
};

}  // namespace duckdb
