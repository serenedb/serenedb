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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <numeric>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/hash/probe.hpp"
#include "iresearch/utils/hash/scatter.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/aggregate/lone_rows.hpp"
#include "server/execution/collection/radix_partitioning.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"

namespace duckdb {

class HashSet {
 public:
  static idx_t SlotsFor(const idx_t most) {
    return std::bit_ceil(std::max(most + most / 2, BUCKET) + BUCKET);
  }

  explicit HashSet(const std::span<hash_t> slots)
    : slots(slots), shift(irs::ScatterShift(slots.size() / BUCKET)) {
    absl::c_fill(slots, FREE);
  }

  bool Add(const hash_t hash) {
    if (hash == FREE) {
      return !std::exchange(has_free, true);
    }
    uint32_t same = 0;
    uint32_t usable = 0;
    const auto bucket = irs::ProbeSlots(
      slots.size() / BUCKET, irs::ScatteredSlot(hash, shift),
      [&](const idx_t at) IRS_FORCE_INLINE {
        const auto held =
          irs::simd::Load<irs::simd::U64x4>(slots.data() + at * BUCKET);
        same = irs::simd::MoveMask(held == hash);
        const uint32_t free = irs::simd::MoveMask(held == FREE);
        usable = same != 0 ? same : free;
        return usable != 0;
      });
    slots[bucket * BUCKET + std::countr_zero(usable)] = hash;
    return same == 0;
  }

  idx_t Count() const {
    return slots.size() - absl::c_count(slots, FREE) + has_free;
  }

  const hash_t* Take() {
    std::ranges::remove(slots, FREE).front() = FREE;
    return slots.data();
  }

 private:
  static constexpr hash_t FREE = 0;
  static constexpr idx_t BUCKET = irs::simd::kLanes<irs::simd::U64x4>;

  const std::span<hash_t> slots;
  const int shift;
  bool has_free = false;
};

class DifferentHashes {
 public:
  explicit DifferentHashes(ClientContext& context) : context(context) {}

  idx_t Count(TupleDataCollection& rows,
              const optional_ptr<const irs::LoneRows> lone_rows,
              TupleDataScanState& scan, const idx_t radix_bits,
              const idx_t max_slice_bits, const bool keeps,
              std::atomic<idx_t>& chunks_to_read,
              std::atomic<idx_t>& read_chunks) {
    D_ASSERT(rows.GetLayout().GetRowWidth() == sizeof(hash_t));
    if (lone_rows) {
      chunks_to_read = rows.ChunkCount();
      return irs::Resolve(keeps, [&]<bool KEEPS> {
        return CountShared<KEEPS>(rows, *lone_rows, scan, read_chunks);
      });
    }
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
      const auto groups = seen.Count();
      if (keeps) {
        kept = seen.Take();
      }
      return groups;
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
            hashes[groups] = hash;
            groups += seen.Add(hash);
          } else {
            seen.Add(hash);
          }
        }
        if constexpr (!KEEPS) {
          groups += seen.Count();
        }
        begin = end;
      }
      return groups;
    });
  }

  const hash_t* TakeKept(const idx_t count) {
    return std::exchange(kept, kept + count);
  }

 private:
  template<bool KEEPS>
  idx_t CountShared(TupleDataCollection& rows, const irs::LoneRows& lone_rows,
                    TupleDataScanState& scan, std::atomic<idx_t>& read_chunks) {
    const auto hashes = KEEPS ? Reserve(sliced, rows.Count()) : nullptr;
    auto seen = EmptySet(lone_rows.SharedCount());
    if (!shared_sel.IsSet()) {
      shared_sel.Initialize(STANDARD_VECTOR_SIZE);
    }
    if (KEEPS && !lone_sel.IsSet()) {
      lone_sel.Initialize(STANDARD_VECTOR_SIZE);
    }
    idx_t groups = 0;
    idx_t offset = 0;
    rows.InitializeScan(scan, std::vector<column_t>(),
                        TupleDataPinProperties::DESTROY_AFTER_DONE);
    while (const auto count = rows.NextChunk(scan)) {
      context.InterruptCheck();
      rows.LocateRows(scan);
      const auto locations =
        FlatVector::GetData<data_ptr_t>(scan.chunk_state.row_locations);
      const auto shared_count = lone_rows.SelectShared(
        offset, count, shared_sel, KEEPS ? &lone_sel : nullptr);
      if constexpr (KEEPS) {
        for (idx_t i = 0; i < count - shared_count; i++) {
          hashes[groups + i] =
            Load<hash_t>(locations[lone_sel.get_index_unsafe(i)]);
        }
      }
      groups += count - shared_count;
      for (idx_t i = 0; i < shared_count; i++) {
        const auto hash =
          Load<hash_t>(locations[shared_sel.get_index_unsafe(i)]);
        if constexpr (KEEPS) {
          hashes[groups] = hash;
        }
        groups += seen.Add(hash);
      }
      offset += count;
      read_chunks.fetch_add(1, std::memory_order_relaxed);
    }
    kept = hashes;
    return groups;
  }

  hash_t* Reserve(AllocatedData& data, const idx_t count) {
    if (const auto size = count * sizeof(hash_t); data.GetSize() < size) {
      data.Reset();
      data = BufferAllocator::Get(context).TryAllocateHuge(size);
    }
    return reinterpret_cast<hash_t*>(data.get());
  }

  HashSet EmptySet(const idx_t most) {
    const auto slots = HashSet::SlotsFor(most);
    return HashSet{{Reserve(table, slots), slots}};
  }

  ClientContext& context;
  AllocatedData sliced;
  AllocatedData table;
  SelectionVector shared_sel;
  SelectionVector lone_sel;
  const hash_t* kept = nullptr;
  std::vector<idx_t> ends;
};

}  // namespace duckdb
