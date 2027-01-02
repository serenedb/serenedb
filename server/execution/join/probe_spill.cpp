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

#include "server/execution/join/probe_spill.hpp"

#include <algorithm>
#include <utility>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/execution/collection/radix_partitioning.hpp"

namespace duckdb {

ProbeSpill::ProbeSpill(ClientContext& context,
                       const std::vector<LogicalType>& types,
                       const idx_t radix_bits)
  : _context{context},
    _types{types},
    _radix_bits{radix_bits},
    _buffer_rows{STANDARD_VECTOR_SIZE >>
                 (std::clamp<idx_t>(radix_bits, 4, 7) - 3)} {
  const auto count = RadixPartitioning::NumberOfPartitions(radix_bits);
  auto& buffer_manager = BufferManager::GetBufferManager(context);
  _allocators.reserve(count);
  for (idx_t i = 0; i < count; i++) {
    auto& allocator = *_allocators.emplace_back(
      std::make_shared<ColumnDataAllocator>(buffer_manager));
    allocator.MakeShared();
    allocator.SetPartitionIndex(i);
  }
}

ProbeSpill::Local& ProbeSpill::RegisterThread() {
  const auto count = _allocators.size();
  auto local = std::make_unique<Local>(std::vector<Partition>(count),
                                       std::vector<uint16_t>(count));
  local->chunk.InitializeEmpty(_types);
  local->slice.InitializeEmpty(_types);
  absl::MutexLock lock{&_mutex};
  return *_locals.emplace_back(std::move(local));
}

void ProbeSpill::Append(Local& local, DataChunk& rows, const Vector& hashes,
                        const SelectionVector& sel, const idx_t count) const {
  if (count == 0) {
    return;
  }
  local.chunk.Reference(rows);
  local.chunk.data.back().Reference(hashes);

  UnifiedVectorFormat hash_format;
  hashes.ToUnifiedFormat(hash_format);
  const auto hash_data = UnifiedVectorFormat::GetData<hash_t>(hash_format);
  const auto radix_bits = _radix_bits;
  const auto counts = local.counts.data();
  uint16_t partition_of[STANDARD_VECTOR_SIZE];
  uint16_t touched[STANDARD_VECTOR_SIZE];
  idx_t touched_count = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto partition_idx = RadixPartitioning::ApplyMask(
      hash_data[hash_format.sel->get_index(sel.get_index_unsafe(i))],
      radix_bits);
    partition_of[i] = partition_idx;
    touched[touched_count] = partition_idx;
    touched_count += counts[partition_idx]++ == 0;
  }

  uint16_t end = 0;
  for (idx_t i = 0; i < touched_count; i++) {
    end += std::exchange(counts[touched[i]], end);
  }
  sel_t grouped[STANDARD_VECTOR_SIZE];
  for (idx_t i = 0; i < count; i++) {
    grouped[counts[partition_of[i]]++] = sel[i];
  }

  idx_t begin = 0;
  for (idx_t i = 0; i < touched_count; i++) {
    const idx_t next = std::exchange(counts[touched[i]], 0);
    AppendTo(local, touched[i], SelectionVector{grouped + begin, next - begin},
             next - begin);
    begin = next;
  }
}

void ProbeSpill::AppendTo(Local& local, const idx_t partition_idx,
                          const SelectionVector& sel, const idx_t count) const {
  auto& partition = local.partitions[partition_idx];
  if (!partition.rows) {
    partition.rows = std::make_unique<ColumnDataCollection>(
      _allocators[partition_idx], _types);
    partition.rows->InitializeAppend(partition.append_state);
    partition.buffer.Initialize(BufferAllocator::Get(_context), _types,
                                _buffer_rows);
  }
  if (count >= _buffer_rows / 2) {
    local.slice.Slice(local.chunk, sel, count);
    partition.rows->Append(partition.append_state, local.slice);
    return;
  }
  partition.buffer.Append(local.chunk, sel, count);
  if (partition.buffer.size() >= _buffer_rows / 2) {
    partition.rows->Append(partition.append_state, partition.buffer);
    partition.buffer.Reset();
  }
}

void ProbeSpill::Finalize() {
  absl::MutexLock lock{&_mutex};
  _partitions.resize(_allocators.size());
  for (auto& local : _locals) {
    for (idx_t i = 0; i < _partitions.size(); i++) {
      auto& from = local->partitions[i];
      if (!from.rows) {
        continue;
      }
      if (from.buffer.size() != 0) {
        from.rows->Append(from.append_state, from.buffer);
      }
      if (_partitions[i]) {
        _partitions[i]->Combine(*from.rows);
      } else {
        _partitions[i] = std::move(from.rows);
      }
    }
    local.reset();
  }
  _locals.clear();
  _allocators.clear();
}

void ProbeSpill::PrepareNextProbe(const ValidityMask& current_partitions) {
  _consumer.reset();
  _current.reset();
  for (idx_t i = 0; i < _partitions.size(); i++) {
    auto& partition = _partitions[i];
    if (!partition || !current_partitions.RowIsValidUnsafe(i)) {
      continue;
    }
    if (_current) {
      _current->Combine(*partition);
      partition.reset();
    } else {
      _current = std::move(partition);
    }
  }
  if (!_current) {
    _current = std::make_unique<ColumnDataCollection>(
      BufferManager::GetBufferManager(_context), _types);
  }
  _consumer.emplace(*_current, irs::Indexes<column_t>(_types.size()));
  _consumer->InitializeScan();
}

}  // namespace duckdb
