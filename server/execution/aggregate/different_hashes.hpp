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

#include <atomic>
#include <numeric>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/collection/radix_partitioning.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"

namespace duckdb {

class DifferentHashes {
 public:
  explicit DifferentHashes(ClientContext& context) : context(context) {}

  idx_t Count(TupleDataCollection& rows, TupleDataScanState& scan,
              const idx_t radix_bits, const idx_t max_slice_bits,
              const bool keeps, std::atomic<idx_t>& chunks_to_read,
              std::atomic<idx_t>& read_chunks) {
    D_ASSERT(rows.GetLayout().GetRowWidth() == sizeof(hash_t));
    const auto cached_groups = GroupedAggregateHashTable::ResizeThreshold(
      PREFETCH_MIN_BYTES / sizeof(hash_t));
    const auto slice_bits =
      GroupedAggregateHashTable::PartitionChunks::SliceBits(
        rows.GetLayout(), rows.Count(), cached_groups, max_slice_bits);
    chunks_to_read = rows.ChunkCount() * (slice_bits == 0 ? 1 : 2);
    const auto visit = [&](const TupleDataPinProperties pins,
                           const auto take) IRS_FORCE_INLINE {
      rows.InitializeScan(scan, std::vector<column_t>(), pins);
      while (const auto count = rows.NextChunk(scan)) {
        context.InterruptCheck();
        rows.LocateRows(scan);
        const auto locations =
          FlatVector::GetData<data_ptr_t>(scan.chunk_state.row_locations);
        for (idx_t i = 0; i < count; i++) {
          take(Load<hash_t>(locations[i]));
        }
        read_chunks.fetch_add(1, std::memory_order_relaxed);
      }
    };
    if (slice_bits == 0) {
      auto seen = EmptySet(rows.Count());
      visit(TupleDataPinProperties::DESTROY_AFTER_DONE,
            [&](const hash_t hash) IRS_FORCE_INLINE { seen.Add(hash); });
      if (keeps) {
        kept = seen.Take().data();
      }
      return seen.Count();
    }
    const auto slice_of =
      [shift = RadixPartitioning::Shift(radix_bits + slice_bits),
       last = (idx_t(1) << slice_bits) - 1](const hash_t hash)
        IRS_FORCE_INLINE { return (hash >> shift) & last; };
    ends.assign(idx_t(1) << slice_bits, 0);
    const auto next = ends.data();
    visit(TupleDataPinProperties::UNPIN_AFTER_DONE,
          [&](const hash_t hash) IRS_FORCE_INLINE { next[slice_of(hash)]++; });
    std::exclusive_scan(ends.begin(), ends.end(), ends.begin(), idx_t(0));
    const auto hashes = Reserve(sliced, rows.Count());
    visit(TupleDataPinProperties::DESTROY_AFTER_DONE,
          [&](const hash_t hash)
            IRS_FORCE_INLINE { hashes[next[slice_of(hash)]++] = hash; });
    kept = hashes;
    return irs::Resolve(keeps, [&]<bool KEEPS> {
      idx_t groups = 0;
      idx_t begin = 0;
      for (const auto end : ends) {
        context.InterruptCheck();
        auto seen = EmptySet(end - begin);
        for (auto i = begin; i < end; i++) {
          const auto hash = hashes[i];
          if constexpr (KEEPS) {
            hashes[groups + seen.Count()] = hash;
          }
          seen.Add(hash);
        }
        groups += seen.Count();
        begin = end;
      }
      return groups;
    });
  }

  const hash_t* TakeKept(const idx_t count) {
    return std::exchange(kept, kept + count);
  }

 private:
  hash_t* Reserve(AllocatedData& data, const idx_t count) {
    if (const auto size = count * sizeof(hash_t); data.GetSize() < size) {
      data.Reset();
      data = BufferAllocator::Get(context).TryAllocateHuge(size);
    }
    return reinterpret_cast<hash_t*>(data.get());
  }

  irs::DifferentKeys EmptySet(const idx_t most) {
    const auto slots = GroupedAggregateHashTable::GetCapacityForCount(most);
    return irs::DifferentKeys{{Reserve(table, slots), slots}};
  }

  ClientContext& context;
  AllocatedData sliced;
  AllocatedData table;
  const hash_t* kept = nullptr;
  std::vector<idx_t> ends;
};

}  // namespace duckdb
