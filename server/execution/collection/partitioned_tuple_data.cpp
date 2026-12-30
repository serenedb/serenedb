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

#include "server/execution/collection/partitioned_tuple_data.hpp"

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <array>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "server/execution/collection/radix_partitioning.hpp"
#include "server/execution/collection/tuple_data_iterator.hpp"

namespace duckdb {

PartitionedTupleData::PartitionedTupleData(
  BufferManager& buffer_manager_p,
  std::shared_ptr<TupleDataLayout> layout_ptr_p, const MemoryTag tag_p,
  const idx_t radix_bits_p, const idx_t hash_col_idx_p, QueryContext context_p,
  const idx_t skip_bits_p)
  : buffer_manager(buffer_manager_p),
    context(context_p),
    stl_allocator(
      std::make_shared<ArenaAllocator>(buffer_manager.GetBufferAllocator())),
    layout_ptr(std::move(layout_ptr_p)),
    layout(*layout_ptr),
    tag(tag_p),
    radix_bits(radix_bits_p),
    hash_col_idx(hash_col_idx_p),
    skip_bits(skip_bits_p),
    count(0),
    data_size(0) {
  D_ASSERT(radix_bits + skip_bits <= RadixPartitioning::MAX_RADIX_BITS);
  D_ASSERT(hash_col_idx < layout.GetTypes().size());
  const auto num_partitions = RadixPartitioning::NumberOfPartitions(radix_bits);
  for (idx_t i = 0; i < num_partitions; i++) {
    partitions.emplace_back(CreatePartitionCollection());
    partitions.back()->SetPartitionIndex(i);
  }
}

std::shared_ptr<TupleDataLayout> PartitionedTupleData::GetLayoutPtr() const {
  return layout_ptr;
}

const TupleDataLayout& PartitionedTupleData::GetLayout() const {
  return *layout_ptr;
}

void PartitionedTupleData::InitializeAppendState(
  PartitionedTupleDataAppendState& state,
  const TupleDataPinProperties properties) const {
  const auto num_partitions = RadixPartitioning::NumberOfPartitions(radix_bits);
  state.partition_pin_states.resize(num_partitions);
  for (auto& pin_state : state.partition_pin_states) {
    pin_state.row_handles.clear();
    pin_state.heap_handles.clear();
    pin_state.properties = properties;
  }
  state.cursors.assign(num_partitions, TupleDataCursor());
  state.advanced_partitions.clear();

  if (state.chunk_state.column_ids.empty()) {
    auto column_count = layout.ColumnCount();
    std::vector<column_t> column_ids;
    column_ids.reserve(column_count);
    for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
      column_ids.emplace_back(col_idx);
    }
    partitions[0]->InitializeChunkState(state.chunk_state,
                                        std::move(column_ids));
  }
  state.chunk_state.chunk_lock = nullptr;
  state.chunk_state.chunk_parts.clear();
}

void PartitionedTupleData::Append(PartitionedTupleDataAppendState& state,
                                  DataChunk& input,
                                  const SelectionVector& append_sel,
                                  const idx_t append_count) {
  TupleDataCollection::ToUnifiedFormat(state.chunk_state, input);
  AppendUnified(state, input, append_sel, append_count);
}

void PartitionedTupleData::AppendUnified(PartitionedTupleDataAppendState& state,
                                         DataChunk& input,
                                         const SelectionVector& append_sel,
                                         const idx_t append_count) {
  D_ASSERT(state.cursors.size() == partitions.size());
  D_ASSERT(skip_bits == 0);
  const auto actual_append_count =
    append_count == DConstants::INVALID_INDEX ? input.size() : append_count;
  if (actual_append_count == 0) {
    return;
  }
  auto& chunk_state = state.chunk_state;
  if (!layout.AllConstant()) {
    TupleDataCollection::ComputeHeapSizes(chunk_state, input, append_sel,
                                          actual_append_count);
  }
  FlatVector::SetSize(chunk_state.row_locations, count_t(actual_append_count));
  const auto& hash_format = chunk_state.vector_data[hash_col_idx].unified;
  const auto heap_sizes = FlatVector::GetData<idx_t>(chunk_state.heap_sizes);
  const auto heap_size = chunk_state.refers_to_strings
                           ? 0
                           : TupleDataCollection::TotalHeapSize(
                               layout, heap_sizes, actual_append_count);
  TakeHashedRows(state, UnifiedVectorFormat::GetData<hash_t>(hash_format),
                 *hash_format.sel, append_sel, actual_append_count, heap_sizes,
                 heap_size, radix_bits);
  partitions[0]->Scatter(chunk_state, input, append_sel, actual_append_count);
  ReleasePreviousBlocks(state);
  count += actual_append_count;
  data_size += actual_append_count * layout.GetRowWidth() + heap_size;
}

template<typename VISIT>
static void VisitLongStrings(const TupleDataLayout& layout,
                             const data_ptr_t rows[], const idx_t count,
                             VISIT&& visit) {
  for (const auto column : layout.GetVariableColumns()) {
    D_ASSERT(layout.GetTypes()[column].InternalType() == PhysicalType::VARCHAR);
    const auto offset = layout.GetOffsets()[column];
    for (idx_t i = 0; i < count; i++) {
      const auto location = rows[i] + offset;
      if (const auto value = Load<string_t>(location); !value.IsInlined()) {
        visit(i, location, value);
      }
    }
  }
}

static void ComputeStringHeapSizes(const TupleDataLayout& layout,
                                   TupleDataChunkState& rows,
                                   const idx_t count) {
  const auto locations = FlatVector::GetData<data_ptr_t>(rows.row_locations);
  const auto heap_sizes = FlatVector::GetDataMutable<idx_t>(rows.heap_sizes);
  std::fill_n(heap_sizes, count, 0);
  VisitLongStrings(layout, locations, count,
                   [&](const idx_t row, data_ptr_t, const string_t& value) {
                     heap_sizes[row] += value.GetSize();
                   });
}

static void CopyRowsAndStrings(const TupleDataLayout& layout,
                               TupleDataChunkState& target,
                               const TupleDataChunkState& source,
                               const idx_t count) {
  const auto rows = FlatVector::GetData<data_ptr_t>(source.row_locations);
  const auto heap_sizes = FlatVector::GetData<idx_t>(source.heap_sizes);
  const auto new_rows = FlatVector::GetData<data_ptr_t>(target.row_locations);
  const auto heaps =
    FlatVector::GetDataMutable<data_ptr_t>(target.heap_locations);
  for (idx_t i = 0; i < count; i++) {
    memcpy(new_rows[i], rows[i], layout.GetRowWidth());
    Store<idx_t>(heap_sizes[i], new_rows[i] + layout.GetHeapSizeOffset());
  }
  VisitLongStrings(
    layout, new_rows, count,
    [&](const idx_t row, const data_ptr_t location, const string_t& value) {
      memcpy(heaps[row], value.GetData(), value.GetSize());
      Store<data_ptr_t>(heaps[row], location + string_t::HEADER_SIZE);
      heaps[row] += value.GetSize();
    });
}

void PartitionedTupleData::Append(PartitionedTupleDataAppendState& state,
                                  TupleDataChunkState& input,
                                  const idx_t append_count,
                                  const idx_t fanout_bits,
                                  const bool own_strings) {
  if (append_count == 0) {
    return;
  }
  if (!state.utility_vector) {
    state.utility_vector = std::make_unique<Vector>(LogicalType::HASH);
  }
  auto& hashes_v = *state.utility_vector;
  hashes_v.SetVectorType(VectorType::FLAT_VECTOR);
  const auto& incremental = *FlatVector::IncrementalSelectionVector();
  partitions[0]->Gather(input.row_locations, incremental, append_count,
                        hash_col_idx, hashes_v, incremental, nullptr);
  const auto hashes = FlatVector::GetDataMutable<hash_t>(hashes_v);
  if (skip_bits != 0) {
    for (idx_t i = 0; i < append_count; i++) {
      hashes[i] <<= skip_bits;
    }
  }
  FlatVector::SetSize(state.chunk_state.row_locations, count_t(append_count));
  if (own_strings) {
    ComputeStringHeapSizes(layout, input, append_count);
  }
  const auto heap_sizes = FlatVector::GetData<idx_t>(input.heap_sizes);
  const auto heap_size =
    TupleDataCollection::TotalHeapSize(layout, heap_sizes, append_count);
  TakeHashedRows(state, hashes, incremental, incremental, append_count,
                 heap_sizes, heap_size, fanout_bits);
  if (own_strings) {
    CopyRowsAndStrings(layout, state.chunk_state, input, append_count);
  } else {
    partitions[0]->CopyRows(state.chunk_state, input, incremental,
                            append_count);
  }
  ReleasePreviousBlocks(state);
  count += append_count;
  data_size += append_count * layout.GetRowWidth() + heap_size;
}

void PartitionedTupleData::TakeHashedRows(
  PartitionedTupleDataAppendState& state, const hash_t* hashes,
  const SelectionVector& hash_sel, const SelectionVector& append_sel,
  const idx_t append_count, const idx_t heap_sizes[],
  const idx_t total_heap_size, const idx_t fanout_bits) {
  const auto rows =
    FlatVector::GetDataMutable<data_ptr_t>(state.chunk_state.row_locations);
  const auto heaps =
    FlatVector::GetDataMutable<data_ptr_t>(state.chunk_state.heap_locations);
  if (radix_bits == 0) {
    const auto advance = [&](const idx_t heap_size) {
      AdvanceCursor(state, 0, heap_size);
    };
    irs::Resolve(total_heap_size != 0, [&]<bool HEAP> IRS_FORCE_INLINE {
      irs::Resolve(layout.HasDestructor(),
                   [&]<bool DESTRUCTOR> IRS_FORCE_INLINE {
                     TupleDataCollection::TakeContiguousRows<HEAP, DESTRUCTOR>(
                       layout, state.cursors[0], rows, heaps, heap_sizes,
                       append_count, advance);
                   });
    });
    return;
  }
  const auto prefetch = fanout_bits >= PREFETCH_MIN_FANOUT_BITS &&
                        fanout_bits <= PREFETCH_MAX_FANOUT_BITS;
  irs::Resolve(total_heap_size != 0, [&]<bool HEAP> IRS_FORCE_INLINE {
    irs::Resolve(layout.HasDestructor(), [&]<bool DESTRUCTOR> IRS_FORCE_INLINE {
      irs::Resolve(prefetch, [&]<bool PREFETCH> IRS_FORCE_INLINE {
        irs::Resolve(hash_sel.IsSet(), [&]<bool HASH_SEL> IRS_FORCE_INLINE {
          irs::Resolve(
            append_sel.IsSet(), [&]<bool APPEND_SEL> IRS_FORCE_INLINE {
              TakeHashedRows<HEAP, DESTRUCTOR, PREFETCH, HASH_SEL, APPEND_SEL>(
                state, rows, heaps, hashes, hash_sel, append_sel, append_count,
                heap_sizes);
            });
        });
      });
    });
  });
}

template<bool HEAP, bool DESTRUCTOR, bool PREFETCH, bool HASH_SEL,
         bool APPEND_SEL>
void PartitionedTupleData::TakeHashedRows(
  PartitionedTupleDataAppendState& state, data_ptr_t rows[], data_ptr_t heaps[],
  const hash_t* hashes, const SelectionVector& hash_sel,
  const SelectionVector& append_sel, const idx_t append_count,
  const idx_t heap_sizes[]) {
  const auto row_width = layout.GetRowWidth();
  const auto bits = radix_bits;
  const auto cursors = state.cursors.data();
  D_ASSERT(append_count <= STANDARD_VECTOR_SIZE);
  std::array<uint16_t, STANDARD_VECTOR_SIZE> partition_of;
  static_assert(RadixPartitioning::MAX_RADIX_BITS <= 16);
  for (idx_t i = 0; i < append_count; i++) {
    const auto row = APPEND_SEL ? append_sel.get_index_unsafe(i) : i;
    const auto hash = hashes[HASH_SEL ? hash_sel.get_index_unsafe(row) : row];
    partition_of[i] =
      static_cast<uint16_t>(RadixPartitioning::ApplyMask(hash, bits));
  }
  for (idx_t i = 0; i < append_count; i++) {
    if (PREFETCH && i + PREFETCH_DISTANCE < append_count) {
      const auto& ahead = cursors[partition_of[i + PREFETCH_DISTANCE]];
      __builtin_prefetch(ahead.rows.next, 1);
      if (HEAP) {
        __builtin_prefetch(ahead.heap.next, 1);
      }
    }
    const auto partition_index = partition_of[i];
    auto& cursor = cursors[partition_index];
    const auto heap_size = HEAP ? heap_sizes[i] : 0;
    if (!cursor.Fits(heap_size)) [[unlikely]] {
      AdvanceCursor(state, partition_index, heap_size);
    }
    const auto row = cursor.rows.Take(row_width);
    rows[i] = row;
    if (HEAP) {
      heaps[i] = cursor.heap.Take(heap_size);
    }
    if (DESTRUCTOR) {
      layout.ClearDestructorStates(row);
    }
  }
}

void PartitionedTupleData::AppendRows(PartitionedTupleDataAppendState& state,
                                      TupleDataChunkState& input,
                                      const idx_t count) {
  Append(state, input, count, radix_bits);
}

void PartitionedTupleData::FlushAppendState(
  PartitionedTupleDataAppendState& state) {
  for (idx_t partition_index = 0; partition_index < partitions.size();
       partition_index++) {
    SDB_IF_FAILURE("in_place_combine_slice_flush") {
      if (skip_bits != 0 && partition_index == 1) {
        throw OutOfMemoryException("in_place_combine_slice_flush");
      }
    }
    FinishAppend(state, partition_index);
  }
  state.advanced_partitions.clear();
}

void PartitionedTupleData::FinishAppend(PartitionedTupleDataAppendState& state,
                                        const idx_t partition_index) {
  partitions[partition_index]->FinishAppend(
    state.partition_pin_states[partition_index],
    state.cursors[partition_index]);
}

void PartitionedTupleData::AdvanceCursor(PartitionedTupleDataAppendState& state,
                                         const idx_t partition_index,
                                         const idx_t heap_size) {
  auto& pin_state = state.partition_pin_states[partition_index];
  partitions[partition_index]->AdvanceCursor(
    pin_state, state.cursors[partition_index], heap_size);
  if (pin_state.properties == TupleDataPinProperties::UNPIN_AFTER_DONE) {
    state.advanced_partitions.push_back(partition_index);
  }
}

void PartitionedTupleData::ReleasePreviousBlocks(
  PartitionedTupleDataAppendState& state) {
  for (const auto partition_index : state.advanced_partitions) {
    partitions[partition_index]->ReleasePreviousBlocks(
      state.partition_pin_states[partition_index]);
  }
  state.advanced_partitions.clear();
}

void PartitionedTupleData::Combine(PartitionedTupleData& other) {
  if (other.Count() == 0) {
    return;
  }

  // Now combine the state's partitions into this
  absl::MutexLock guard(lock);
  if (partitions.empty()) {
    // This is the first merge, we just copy them over
    partitions = std::move(other.partitions);
  } else {
    D_ASSERT(partitions.size() == other.partitions.size());
    // Combine the append state's partitions into this PartitionedTupleData
    for (idx_t i = 0; i < other.partitions.size(); i++) {
      partitions[i]->Combine(*other.partitions[i]);
    }
  }
  this->count += other.count;
  this->data_size += other.data_size;
  other.count = 0;
  other.data_size = 0;
  Verify();
}

void PartitionedTupleData::Reset() {
  for (auto& partition : partitions) {
    partition->Reset();
  }
  this->count = 0;
  this->data_size = 0;
  Verify();
}

void PartitionedTupleData::Repartition(
  ClientContext& context, PartitionedTupleData& new_partitioned_data,
  optional_ptr<PartitionedTupleDataRepartitionKeyTracker> key_tracker,
  const bool own_strings, const TupleDataPinProperties properties) {
  D_ASSERT(layout.GetTypes() == new_partitioned_data.layout.GetTypes());

  if (partitions.size() == new_partitioned_data.partitions.size() &&
      !own_strings) {
    new_partitioned_data.Combine(*this);
    return;
  }

  // Repartitioning only ever goes to more partitions - fewer would underflow
  // the partition math and index out of bounds, so throw instead of corrupting
  // memory.
  if (partitions.size() > new_partitioned_data.partitions.size()) {
    throw InternalException(
      "PartitionedTupleData::Repartition into fewer partitions (%llu -> %llu)",
      partitions.size(), new_partitioned_data.partitions.size());
  }

  const auto fanout_bits = new_partitioned_data.radix_bits - radix_bits;
  const auto multiplier = RadixPartitioning::NumberOfPartitions(fanout_bits);
  PartitionedTupleDataAppendState append_state;
  new_partitioned_data.InitializeAppendState(append_state, properties);
  try {
    for (idx_t partition_idx = 0; partition_idx < partitions.size();
         partition_idx++) {
      auto& partition = *partitions[partition_idx];

      if (partition.Count() > 0) {
        TupleDataChunkIterator iterator(
          partition, TupleDataPinProperties::DESTROY_AFTER_DONE, true);
        auto& chunk_state = iterator.GetChunkState();
        bool tracked_chunk_moved = false;
        absl::Cleanup drop_moved = [&] {
          partition.RemoveFirstChunks(iterator.GetCurrentChunkIndex() +
                                      (tracked_chunk_moved ? 1 : 0));
          count = 0;
          data_size = 0;
          for (auto& remaining : partitions) {
            count += remaining->Count();
            data_size += remaining->data_size;
          }
        };
        do {
          // Check for interrupts with each chunk
          context.InterruptCheck();
          const auto count = iterator.GetCurrentChunkCount();
          new_partitioned_data.Append(append_state, chunk_state, count,
                                      fanout_bits, own_strings);
          if (key_tracker) {
            tracked_chunk_moved = true;
            key_tracker->RepartitionChunk(partition, chunk_state, append_state,
                                          count);
            tracked_chunk_moved = false;
          }
        } while (iterator.Next());
        std::move(drop_moved).Cancel();

        // We take the most significant digits as the partition index
        // When repartitioning, e.g., partition 0 from "old" goes into the first
        // N partitions in "new" When partition 0 is done, we can already
        // finalize the append states, unpinning blocks
        const auto from_idx = partition_idx * multiplier;
        for (idx_t partition_index = from_idx;
             partition_index < from_idx + multiplier; partition_index++) {
          new_partitioned_data.FinishAppend(append_state, partition_index);
        }
      }
      partitions[partition_idx]->Reset();
    }
  } catch (...) {
    new_partitioned_data.FlushAppendState(append_state);
    throw;
  }
  new_partitioned_data.FlushAppendState(append_state);

  count = 0;
  data_size = 0;

  Verify();
}

void PartitionedTupleData::Unpin() {
  for (auto& partition : partitions) {
    partition->Unpin();
  }
}

std::unique_ptr<TupleDataCollection> PartitionedTupleData::GetUnpartitioned() {
  auto data_collection = std::move(partitions[0]);
  partitions[0] = std::make_unique<TupleDataCollection>(
    buffer_manager, layout_ptr, tag, nullptr, context);

  for (idx_t i = 1; i < partitions.size(); i++) {
    data_collection->Combine(*partitions[i]);
  }
  count = 0;
  data_size = 0;

  data_collection->Verify();
  Verify();

  return data_collection;
}

idx_t PartitionedTupleData::Count() const { return count; }

idx_t PartitionedTupleData::SizeInBytes() const {
  return data_size + stl_allocator->AllocationSize();
}

idx_t PartitionedTupleData::GetAllocatedSizeInBytes() const {
  idx_t result = stl_allocator->AllocationSize();
  for (const auto& partition : partitions) {
    result += partition->GetBlockAllocationSize();
  }
  return result;
}

idx_t PartitionedTupleData::PartitionCount() const { return partitions.size(); }

void PartitionedTupleData::GetSizesAndCounts(
  std::span<idx_t> partition_sizes, std::span<idx_t> partition_counts) const {
  D_ASSERT(partition_sizes.size() == PartitionCount());
  D_ASSERT(partition_sizes.size() == partition_counts.size());
  for (idx_t i = 0; i < PartitionCount(); i++) {
    auto& partition = *partitions[i];
    partition_sizes[i] += partition.SizeInBytes();
    partition_counts[i] += partition.Count();
  }
}

std::vector<idx_t> PartitionedTupleData::GetRowCounts(
  const PartitionedTupleDataAppendState& state) const {
  std::vector<idx_t> counts;
  counts.reserve(partitions.size());
  for (idx_t i = 0; i < partitions.size(); ++i) {
    counts.push_back(GetRowCount(state, i));
  }
  return counts;
}

void PartitionedTupleData::Verify() const {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  idx_t total_count = 0;
  idx_t total_size = 0;
  for (auto& partition : partitions) {
    partition->Verify();
    total_count += partition->Count();
    total_size += partition->data_size;
  }
  D_ASSERT(total_count == this->count);
  D_ASSERT(total_size == this->data_size);
#endif
}

// LCOV_EXCL_STOP

}  // namespace duckdb
