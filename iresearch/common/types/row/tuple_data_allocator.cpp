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

#include "iresearch/common/types/row/tuple_data_allocator.hpp"

#include <absl/cleanup/cleanup.h>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/sorting/sort_key.hpp"
#include "iresearch/common/types/row/tuple_data_segment.hpp"
#include "iresearch/common/types/row/tuple_data_states.hpp"
#include "iresearch/storage/buffer/block_handle.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {

using ValidityBytes = TupleDataLayout::ValidityBytes;

TupleDataBlock::TupleDataBlock(std::shared_ptr<BlockHandle> handle_p,
                               idx_t capacity_p)
  : handle(std::move(handle_p)), capacity(capacity_p), size(0) {}

TupleDataBlock::TupleDataBlock(TupleDataBlock&& other) noexcept
  : capacity(0), size(0) {
  std::swap(handle, other.handle);
  std::swap(capacity, other.capacity);
  std::swap(size, other.size);
}

TupleDataAllocator::TupleDataAllocator(
  BufferManager& buffer_manager, std::shared_ptr<TupleDataLayout> layout_ptr_p,
  MemoryTag tag_p, std::shared_ptr<ArenaAllocator> stl_allocator_p,
  QueryContext context_p)
  : stl_allocator(std::move(stl_allocator_p)),
    buffer_manager(buffer_manager),
    context(context_p),
    layout_ptr(std::move(layout_ptr_p)),
    layout(*layout_ptr),
    tag(tag_p),
    row_blocks(*stl_allocator),
    heap_blocks(*stl_allocator) {}

TupleDataAllocator::TupleDataAllocator(TupleDataAllocator& allocator)
  : TupleDataAllocator(allocator.buffer_manager, allocator.layout_ptr,
                       allocator.tag, allocator.stl_allocator,
                       allocator.context) {}

void TupleDataAllocator::SetDestroyBufferUponUnpin() {
  DestroyRowBlocks(0, row_blocks.size());
  if (!layout.AllConstant()) {
    DestroyHeapBlocks(0, heap_blocks.size());
  }
}

void TupleDataAllocator::Reset() {
  // Mark existing blocks for cleanup when they are unpinned, then drop our
  // references. Avoids copy-constructing a fresh TupleDataAllocator object just
  // to clear the block lists.
  SetDestroyBufferUponUnpin();
  row_blocks.clear();
  heap_blocks.clear();
}

void TupleDataAllocator::DestroyRowBlocks(const idx_t row_block_begin,
                                          const idx_t row_block_end) {
  if (row_block_begin == row_block_end) {
    return;
  }
  for (idx_t block_idx = row_block_begin; block_idx < row_block_end;
       block_idx++) {
    auto& block = row_blocks[block_idx];
    if (block.handle) {
      block.handle->GetMemory().SetDestroyBufferUpon(DestroyBufferUpon::UNPIN);
    }
  }
}

void TupleDataAllocator::DestroyHeapBlocks(const idx_t heap_block_begin,
                                           const idx_t heap_block_end) {
  D_ASSERT(!layout.AllConstant());
  if (heap_block_begin == heap_block_end) {
    return;
  }
  for (idx_t block_idx = heap_block_begin; block_idx < heap_block_end;
       block_idx++) {
    auto& block = heap_blocks[block_idx];
    if (block.handle) {
      block.handle->GetMemory().SetDestroyBufferUpon(DestroyBufferUpon::UNPIN);
    }
  }
}

TupleDataAllocator::~TupleDataAllocator() { SetDestroyBufferUponUnpin(); }

BufferManager& TupleDataAllocator::GetBufferManager() { return buffer_manager; }

Allocator& TupleDataAllocator::GetAllocator() {
  return buffer_manager.GetBufferAllocator();
}

ArenaAllocator& TupleDataAllocator::GetStlAllocator() { return *stl_allocator; }

const TupleDataLayout& TupleDataAllocator::GetLayout() const { return layout; }

idx_t TupleDataAllocator::RowBlockCount() const { return row_blocks.size(); }

idx_t TupleDataAllocator::HeapBlockCount() const { return heap_blocks.size(); }

idx_t TupleDataAllocator::GetBlockAllocationSize() const {
  idx_t result = 0;
  for (const auto& block : row_blocks) {
    result += block.capacity;
  }
  for (const auto& block : heap_blocks) {
    result += block.capacity;
  }
  return result;
}

void TupleDataAllocator::SetPartitionIndex(const idx_t index) {
  D_ASSERT(!partition_index.IsValid());
  D_ASSERT(row_blocks.empty() && heap_blocks.empty());
  partition_index = index;
}

idx_t TupleDataAllocator::GetPartitionIndex() const {
  return partition_index.GetIndex();
}

idx_t TupleDataAllocator::CommitCursor(TupleDataSegment& segment,
                                       TupleDataCursor& cursor) {
  D_ASSERT(this == segment.allocator.get());
  const auto row_width = layout.GetRowWidth();
  const auto count = cursor.rows.Uncommitted() / row_width;
  const auto heap_size = cursor.heap.Uncommitted();
  D_ASSERT(count != 0);
  auto& chunks = segment.chunks;
  if (chunks.empty() || chunks.back()->count == STANDARD_VECTOR_SIZE) {
    chunks.push_back(stl_allocator->MakePtr<TupleDataChunk>(
      *stl_allocator->Make<absl::Mutex>()));
  }
  auto& chunk = *chunks.back();
  D_ASSERT(chunk.count + count <= STANDARD_VECTOR_SIZE);
  auto& row_block = row_blocks.back();
  const auto row_block_index = NumericCast<uint32_t>(row_blocks.size() - 1);
  const data_ptr_t base_heap_ptr =
    heap_size == 0 ? nullptr
                   : cursor.heap.committed_end - heap_blocks.back().size;
  TupleDataChunkPart* part = nullptr;
  if (!chunk.part_ids.Empty()) {
    auto& last = *segment.chunk_parts[chunk.part_ids.End() - 1];
    const auto rows_follow =
      last.row_block_index == row_block_index &&
      last.row_block_offset + last.count * row_width == row_block.size;
    const auto heap_follows =
      heap_size == 0 || last.total_heap_size == 0 ||
      (last.heap_block_index == heap_blocks.size() - 1 &&
       last.heap_block_offset + last.total_heap_size ==
         heap_blocks.back().size &&
       last.base_heap_ptr == base_heap_ptr);
    if (rows_follow && heap_follows) {
      part = &last;
    }
  }
  if (!part) {
    absl::Cleanup drop_empty = [&] {
      if (chunk.count == 0) {
        chunks.pop_back();
      }
    };
    auto part_ptr =
      stl_allocator->MakePtr<TupleDataChunkPart>(chunk.lock.get());
    part_ptr->row_block_index = row_block_index;
    part_ptr->row_block_offset = NumericCast<uint32_t>(row_block.size);
    part_ptr->count = 0;
    part_ptr->SetHeapEmpty();
    part = &chunk.AddPart(segment, std::move(part_ptr));
    std::move(drop_empty).Cancel();
  }
  if (heap_size != 0) {
    auto& heap_block = heap_blocks.back();
    if (part->total_heap_size == 0) {
      part->heap_block_index = NumericCast<uint32_t>(heap_blocks.size() - 1);
      part->heap_block_offset = NumericCast<uint32_t>(heap_block.size);
      part->base_heap_ptr = base_heap_ptr;
      chunk.heap_block_ids.Insert(part->heap_block_index);
    }
    part->total_heap_size += heap_size;
    heap_block.size += heap_size;
    heap_block.handle->GetMemory().SetUsedSize(heap_block.size);
  }
  part->count += NumericCast<uint32_t>(count);
  chunk.count += count;
  row_block.size += count * row_width;
  row_block.handle->GetMemory().SetUsedSize(row_block.size);
  segment.count += count;
  segment.data_size += count * row_width + heap_size;
  cursor.rows.committed_end = cursor.rows.next;
  cursor.heap.committed_end = cursor.heap.next;
  segment.Verify();
  return count;
}

void TupleDataAllocator::AdvanceCursor(TupleDataSegment& segment,
                                       TupleDataPinState& pin_state,
                                       TupleDataCursor& cursor,
                                       const idx_t heap_size) {
  D_ASSERT(this == segment.allocator.get());
  D_ASSERT(cursor.UncommittedBytes() == 0);
  if (cursor.rows.next == cursor.rows.limit) {
    const auto row_width = layout.GetRowWidth();
    if (row_blocks.empty() ||
        row_blocks.back().RemainingCapacity() < row_width) {
      CreateRowBlock(segment, pin_state);
    }
    const auto& row_block = row_blocks.back();
    const auto& chunks = segment.chunks;
    const auto chunk_rows =
      STANDARD_VECTOR_SIZE -
      (chunks.empty() ? 0 : chunks.back()->count % STANDARD_VECTOR_SIZE);
    const auto block =
      PinRowBlock(pin_state, NumericCast<uint32_t>(row_blocks.size() - 1))
        .GetDataMutable();
    cursor.rows.Assign(
      block + row_block.size,
      std::min(row_block.RemainingCapacity(row_width), chunk_rows) * row_width);
  }
  if (heap_size > cursor.heap.Free()) {
    if (heap_blocks.empty() ||
        heap_blocks.back().RemainingCapacity() < heap_size) {
      CreateHeapBlock(segment, pin_state,
                      std::max(buffer_manager.GetBlockSize(), heap_size));
    }
    const auto& heap_block = heap_blocks.back();
    const auto block =
      PinHeapBlock(pin_state, NumericCast<uint32_t>(heap_blocks.size() - 1))
        .GetDataMutable();
    cursor.heap.Assign(block + heap_block.size, heap_block.RemainingCapacity());
  }
  if (pin_state.properties == TupleDataPinProperties::KEEP_EVERYTHING_PINNED) {
    ReleasePreviousBlocks(pin_state, segment);
  }
}

void TupleDataAllocator::ReleasePreviousBlocks(TupleDataPinState& pin_state,
                                               TupleDataSegment& segment) {
  D_ASSERT(this == segment.allocator.get());
  const auto release = [&](arena_vector<BufferHandle>& pinned_handles,
                           buffer_handle_map_t& handles,
                           arena_vector<TupleDataBlock>& blocks) {
    if (handles.empty() || blocks.empty()) {
      return;
    }
    ContinuousIdSet current;
    current.Insert(NumericCast<uint32_t>(blocks.size() - 1));
    ReleaseOrStoreHandlesInternal(segment, pinned_handles, handles, current,
                                  blocks, pin_state.properties);
  };
  release(segment.pinned_row_handles, pin_state.row_handles, row_blocks);
  release(segment.pinned_heap_handles, pin_state.heap_handles, heap_blocks);
}

void TupleDataAllocator::InitializeChunkState(
  TupleDataSegment& segment, TupleDataPinState& pin_state,
  TupleDataChunkState& chunk_state, idx_t chunk_idx, bool init_heap,
  optional_ptr<SortKeyPayloadState> sort_key_payload_state) {
  D_ASSERT(this == segment.allocator.get());
  D_ASSERT(chunk_idx < segment.ChunkCount());
  auto& chunk = *segment.chunks[chunk_idx];

  // Release or store any handles that are no longer required:
  // We can't release the heap here if the current chunk's heap_block_ids is
  // empty, because if we are iterating with PinProperties::DESTROY_AFTER_DONE,
  // we might destroy a heap block that is needed by a later chunk, e.g., when
  // chunk 0 needs heap block 0, chunk 1 does not need any heap blocks, and
  // chunk 2 needs heap block 0 again
  ReleaseOrStoreHandles(pin_state, segment, chunk,
                        !chunk.heap_block_ids.Empty());

  chunk_state.chunk_parts.clear();
  for (auto part_id = chunk.part_ids.Start(); part_id < chunk.part_ids.End();
       part_id++) {
    chunk_state.chunk_parts.emplace_back(*segment.chunk_parts[part_id]);
  }

  InitializeChunkStateInternal(pin_state, chunk_state, init_heap,
                               chunk_state.chunk_parts, sort_key_payload_state);
  FlatVector::SetSize(chunk_state.row_locations, chunk.count);

  chunk_state.chunk_lock = &chunk.lock.get();
}

static inline void InitializeHeapSizes(const data_ptr_t row_locations[],
                                       idx_t heap_sizes[], const idx_t offset,
                                       const idx_t next,
                                       const TupleDataChunkPart& part,
                                       const idx_t heap_size_offset) {
  // Read the heap sizes from the rows
  for (idx_t i = 0; i < next; i++) {
    auto idx = offset + i;
    heap_sizes[idx] = Load<idx_t>(row_locations[idx] + heap_size_offset);
  }

  // Verify total size
#ifdef D_ASSERT_IS_ENABLED
  idx_t total_heap_size = 0;
  for (idx_t i = 0; i < next; i++) {
    auto idx = offset + i;
    total_heap_size += heap_sizes[idx];
  }
  D_ASSERT(total_heap_size == part.total_heap_size);
#endif
}

template<SortKeyType SORT_KEY_TYPE>
void TemplatedSortKeySetPayload(const data_ptr_t row_locations[],
                                const idx_t offset, const idx_t count,
                                TupleDataChunkState& sort_key_chunk_state) {
  using SORT_KEY = SortKey<SORT_KEY_TYPE>;
  const auto sort_keys =
    FlatVector::GetData<SORT_KEY* const>(sort_key_chunk_state.row_locations);

  absl::MutexLock guard(*sort_key_chunk_state.chunk_lock);
  if (sort_keys[offset]->GetPayload() == row_locations[offset]) {
    return;  // Still the same
  }

  // Changed: set new pointers
  for (idx_t i = offset; i < offset + count; i++) {
    sort_keys[i]->SetPayload(row_locations[i]);
  }
}

void SortKeySetPayload(const data_ptr_t row_locations[], const idx_t offset,
                       const idx_t count,
                       const SortKeyPayloadState& sort_key_payload_state) {
  switch (sort_key_payload_state.sort_key_type) {
#define DUCKDB_SORT_KEY_CASE(SORT_KEY_TYPE)                 \
  case SortKeyType::SORT_KEY_TYPE:                          \
    TemplatedSortKeySetPayload<SortKeyType::SORT_KEY_TYPE>( \
      row_locations, offset, count,                         \
      sort_key_payload_state.sort_key_chunk_state);         \
    break;
    DUCKDB_FOR_EACH_PAYLOAD_SORT_KEY_TYPE(DUCKDB_SORT_KEY_CASE)
#undef DUCKDB_SORT_KEY_CASE
    default:
      throw NotImplementedException(
        "SortKeySetPayload for %s",
        magic_enum::enum_name(sort_key_payload_state.sort_key_type));
  }
}

void TupleDataAllocator::InitializeChunkStateInternal(
  TupleDataPinState& pin_state, TupleDataChunkState& chunk_state,
  const bool init_heap,
  std::vector<std::reference_wrapper<TupleDataChunkPart>>& parts,
  optional_ptr<SortKeyPayloadState> sort_key_payload_state) {
  const auto row_locations =
    FlatVector::GetDataMutable<data_ptr_t>(chunk_state.row_locations);
  const auto heap_sizes =
    FlatVector::GetDataMutable<idx_t>(chunk_state.heap_sizes);
  const auto heap_locations =
    FlatVector::GetDataMutable<data_ptr_t>(chunk_state.heap_locations);

  idx_t offset = 0;
  for (auto& part_ref : parts) {
    auto& part = part_ref.get();
    const auto next = part.count;

    // Set up row locations for the scan
    const auto row_width = layout.GetRowWidth();
    const auto base_row_ptr = GetRowPointer(pin_state, part);
    for (idx_t i = 0; i < next; i++) {
      row_locations[offset + i] = base_row_ptr + i * row_width;
    }

    if (sort_key_payload_state) {
      D_ASSERT(
        !layout.IsSortKeyLayout());  // This must be the payload collection
      // SortKeySetPayload() guards sort-key payload mutations with the sort-key
      // chunk lock. Avoid nesting part.lock with that lock, which can introduce
      // lock-order inversions.
      SortKeySetPayload(row_locations, offset, next, *sort_key_payload_state);
    }

    if (layout.AllConstant()) {  // Can't have a heap
      offset += next;
      continue;
    }

    if (part.total_heap_size == 0) {
      if (init_heap) {  // No heap, but we need the heap sizes
        InitializeHeapSizes(row_locations, heap_sizes, offset, next, part,
                            layout.GetHeapSizeOffset());
      }
      offset += next;
      continue;
    }

    // Check if heap block has changed - re-compute the pointers within each row
    // if so
    std::atomic_ref<data_ptr_t> base_heap_ptr(part.base_heap_ptr);
    if (pin_state.properties != TupleDataPinProperties::ALREADY_PINNED) {
      const auto new_base_heap_ptr = GetBaseHeapPointer(pin_state, part);
      if (base_heap_ptr.load(std::memory_order_acquire) != new_base_heap_ptr) {
        absl::MutexLock guard(part.lock);
        const auto old_base_heap_ptr =
          base_heap_ptr.load(std::memory_order_relaxed);
        if (old_base_heap_ptr != new_base_heap_ptr) {
          Vector old_heap_ptrs(Value::POINTER(CastPointerToValue(
                                 old_base_heap_ptr + part.heap_block_offset)),
                               count_t(next));
          Vector new_heap_ptrs(Value::POINTER(CastPointerToValue(
                                 new_base_heap_ptr + part.heap_block_offset)),
                               count_t(next));
          RecomputeHeapPointers(
            old_heap_ptrs, *ConstantVector::ZeroSelectionVector(),
            row_locations, new_heap_ptrs, offset, next, layout, 0);
          base_heap_ptr.store(new_base_heap_ptr, std::memory_order_release);
        }
      }
    }

    if (init_heap) {
      InitializeHeapSizes(row_locations, heap_sizes, offset, next, part,
                          layout.GetHeapSizeOffset());
      heap_locations[offset] =
        base_heap_ptr.load(std::memory_order_acquire) + part.heap_block_offset;
      for (idx_t i = 1; i < next; i++) {
        auto idx = offset + i;
        heap_locations[idx] = heap_locations[idx - 1] + heap_sizes[idx - 1];
      }
    }

    offset += next;
  }
  D_ASSERT(offset <= STANDARD_VECTOR_SIZE);
}

static inline void VerifyStrings(const TupleDataLayout& layout,
                                 const LogicalTypeId type_id,
                                 const data_ptr_t row_locations[],
                                 const idx_t col_idx,
                                 const idx_t base_col_offset,
                                 const idx_t col_offset, const idx_t offset,
                                 const idx_t count) {
#ifdef D_ASSERT_IS_ENABLED
  if (type_id != LogicalTypeId::VARCHAR) {
    return;
  }
  idx_t entry_idx;
  idx_t idx_in_entry;
  ValidityBytes::GetEntryIndex(col_idx, entry_idx, idx_in_entry);
  for (idx_t i = 0; i < count; i++) {
    const auto& row_location = row_locations[offset + i] + base_col_offset;
    const auto valid = layout.CannotHaveNull() ||
                       ValidityBytes::RowIsValid(
                         ValidityBytes(row_location, layout.ColumnCount())
                           .GetValidityEntryUnsafe(entry_idx),
                         idx_in_entry);
    if (valid) {
      auto recomputed_string = Load<string_t>(row_location + col_offset);
      recomputed_string.Verify();
    }
  }
#endif
}

template<SortKeyType SORT_KEY_TYPE>
void SortKeyRecomputeHeapPointers(Vector& old_heap_ptrs,
                                  const SelectionVector& old_heap_sel,
                                  const data_ptr_t row_locations[],
                                  Vector& new_heap_ptrs, const idx_t offset,
                                  const idx_t count) {
  using SORT_KEY = SortKey<SORT_KEY_TYPE>;
  auto sort_keys = reinterpret_cast<SORT_KEY* const*>(row_locations);

  const auto old_heap_locations =
    FlatVector::GetData<data_ptr_t>(old_heap_ptrs);

  UnifiedVectorFormat new_heap_data;
  new_heap_ptrs.ToUnifiedFormat(new_heap_data);
  const auto new_heap_locations =
    UnifiedVectorFormat::GetData<data_ptr_t>(new_heap_data);
  const auto& new_heap_sel = *new_heap_data.sel;

  if (!old_heap_sel.IsSet() && !new_heap_sel.IsSet()) {
    // Fast path
    for (idx_t i = 0; i < count; i++) {
      const auto idx = offset + i;
      const auto& old_heap_ptr = old_heap_locations[idx];
      const auto& new_heap_ptr = new_heap_locations[idx];

      auto& sort_key = *sort_keys[idx];
      const auto diff = sort_key.GetData() - old_heap_ptr;
      sort_keys[idx]->SetData(new_heap_ptr + diff);
    }
  } else {
    for (idx_t i = 0; i < count; i++) {
      const auto idx = offset + i;
      const auto& old_heap_ptr =
        old_heap_locations[old_heap_sel.get_index(idx)];
      const auto& new_heap_ptr =
        new_heap_locations[new_heap_sel.get_index(idx)];

      auto& sort_key = *sort_keys[idx];
      const auto diff = sort_key.GetData() - old_heap_ptr;
      sort_keys[idx]->SetData(new_heap_ptr + diff);
    }
  }
}

void TupleDataAllocator::RecomputeHeapPointers(
  Vector& old_heap_ptrs, const SelectionVector& old_heap_sel,
  const data_ptr_t row_locations[], Vector& new_heap_ptrs, const idx_t offset,
  const idx_t count, const TupleDataLayout& layout,
  const idx_t base_col_offset) {
  if (layout.IsSortKeyLayout()) {
    switch (layout.GetSortKeyType()) {
      case SortKeyType::NO_PAYLOAD_VARIABLE_32:
        SortKeyRecomputeHeapPointers<SortKeyType::NO_PAYLOAD_VARIABLE_32>(
          old_heap_ptrs, old_heap_sel, row_locations, new_heap_ptrs, offset,
          count);
        break;
      case SortKeyType::PAYLOAD_VARIABLE_32:
        SortKeyRecomputeHeapPointers<SortKeyType::PAYLOAD_VARIABLE_32>(
          old_heap_ptrs, old_heap_sel, row_locations, new_heap_ptrs, offset,
          count);
        break;
      default:
        throw NotImplementedException(
          "SortKeyRecomputeHeapPointers for %s",
          magic_enum::enum_name(layout.GetSortKeyType()));
    }
    return;
  }

  const auto old_heap_locations =
    FlatVector::GetData<data_ptr_t>(old_heap_ptrs);

  UnifiedVectorFormat new_heap_data;
  new_heap_ptrs.ToUnifiedFormat(new_heap_data);
  const auto new_heap_locations =
    UnifiedVectorFormat::GetData<data_ptr_t>(new_heap_data);
  const auto new_heap_sel = *new_heap_data.sel;

  const auto all_valid = layout.CannotHaveNull();
  const auto column_count = layout.ColumnCount();

  for (const auto& col_idx : layout.GetVariableColumns()) {
    const auto& col_offset = layout.GetOffsets()[col_idx];

    // Precompute mask indexes
    idx_t entry_idx;
    idx_t idx_in_entry;
    ValidityBytes::GetEntryIndex(col_idx, entry_idx, idx_in_entry);

    const auto& type = layout.GetTypes()[col_idx];
    switch (type.InternalType()) {
      case PhysicalType::VARCHAR: {
        for (idx_t i = 0; i < count; i++) {
          const auto idx = offset + i;
          const auto& row_location = row_locations[idx] + base_col_offset;
          const auto valid =
            all_valid ||
            ValidityBytes::RowIsValid(ValidityBytes(row_location, column_count)
                                        .GetValidityEntryUnsafe(entry_idx),
                                      idx_in_entry);
          if (!valid) {
            continue;
          }

          const auto& old_heap_ptr =
            old_heap_locations[old_heap_sel.get_index(idx)];
          const auto& new_heap_ptr =
            new_heap_locations[new_heap_sel.get_index(idx)];

          const auto string_location = row_location + col_offset;
          if (Load<uint32_t>(string_location) > string_t::INLINE_LENGTH &&
              (base_col_offset != 0 ||
               Load<idx_t>(row_location + layout.GetHeapSizeOffset()) != 0)) {
            const auto string_ptr_location =
              string_location + string_t::HEADER_SIZE;
            const auto string_ptr = Load<data_ptr_t>(string_ptr_location);
            const auto diff = string_ptr - old_heap_ptr;
            D_ASSERT(diff >= 0);
            Store<data_ptr_t>(new_heap_ptr + diff, string_ptr_location);
          }
        }
        VerifyStrings(layout, type.id(), row_locations, col_idx,
                      base_col_offset, col_offset, offset, count);
        break;
      }
      case PhysicalType::LIST:
      case PhysicalType::ARRAY: {
        for (idx_t i = 0; i < count; i++) {
          const auto idx = offset + i;
          const auto& row_location = row_locations[idx] + base_col_offset;
          const auto valid =
            all_valid ||
            ValidityBytes::RowIsValid(ValidityBytes(row_location, column_count)
                                        .GetValidityEntryUnsafe(entry_idx),
                                      idx_in_entry);
          if (!valid) {
            continue;
          }

          const auto& old_heap_ptr =
            old_heap_locations[old_heap_sel.get_index(idx)];
          const auto& new_heap_ptr =
            new_heap_locations[new_heap_sel.get_index(idx)];

          const auto& list_ptr_location = row_location + col_offset;
          const auto list_ptr = Load<data_ptr_t>(list_ptr_location);
          const auto diff = list_ptr - old_heap_ptr;
          D_ASSERT(diff >= 0);
          Store<data_ptr_t>(new_heap_ptr + diff, list_ptr_location);
        }
        break;
      }
      case PhysicalType::STRUCT: {
        const auto& struct_layout = layout.GetStructLayout(col_idx);
        if (!struct_layout.AllConstant()) {
          RecomputeHeapPointers(old_heap_ptrs, old_heap_sel, row_locations,
                                new_heap_ptrs, offset, count, struct_layout,
                                base_col_offset + col_offset);
        }
        break;
      }
      default:
        break;
    }
  }
}
void TupleDataAllocator::FindHeapPointers(TupleDataChunkState& chunk_state,
                                          SelectionVector& not_found,
                                          idx_t& not_found_count,
                                          const TupleDataLayout& layout,
                                          const idx_t base_col_offset) {
  D_ASSERT(!layout.AllConstant());
  const auto row_locations =
    FlatVector::GetData<data_ptr_t>(chunk_state.row_locations);
  const auto heap_locations =
    FlatVector::GetDataMutable<data_ptr_t>(chunk_state.heap_locations);

  const auto all_valid = layout.CannotHaveNull();
  const auto column_count = layout.ColumnCount();

  for (const auto& col_idx : layout.GetVariableColumns()) {
    if (not_found_count == 0) {
      return;
    }
    const auto& col_offset = layout.GetOffsets()[col_idx];

    // Precompute mask indexes
    idx_t entry_idx;
    idx_t idx_in_entry;
    ValidityBytes::GetEntryIndex(col_idx, entry_idx, idx_in_entry);

    idx_t next_not_found_count = 0;
    const auto& type = layout.GetTypes()[col_idx];
    switch (type.InternalType()) {
      case PhysicalType::VARCHAR: {
        for (idx_t i = 0; i < not_found_count; i++) {
          const auto idx = not_found.get_index(i);
          const auto& row_location = row_locations[idx] + base_col_offset;
          D_ASSERT(FlatVector::GetData<idx_t>(chunk_state.heap_sizes)[idx] !=
                   0);

          const auto valid =
            all_valid ||
            ValidityBytes::RowIsValid(ValidityBytes(row_location, column_count)
                                        .GetValidityEntryUnsafe(entry_idx),
                                      idx_in_entry);
          if (valid) {
            const auto string_location = row_location + col_offset;
            if (Load<uint32_t>(string_location) > string_t::INLINE_LENGTH) {
              const auto string_ptr_location =
                string_location + string_t::HEADER_SIZE;
              heap_locations[idx] = Load<data_ptr_t>(string_ptr_location);
              continue;
            }
          }
          not_found.set_index(next_not_found_count++, idx);
        }
        not_found_count = next_not_found_count;
        break;
      }
      case PhysicalType::LIST:
      case PhysicalType::ARRAY: {
        for (idx_t i = 0; i < not_found_count; i++) {
          const auto idx = not_found.get_index(i);
          const auto& row_location = row_locations[idx] + base_col_offset;
          D_ASSERT(FlatVector::GetData<idx_t>(chunk_state.heap_sizes)[idx] !=
                   0);

          const auto valid =
            all_valid ||
            ValidityBytes::RowIsValid(ValidityBytes(row_location, column_count)
                                        .GetValidityEntryUnsafe(entry_idx),
                                      idx_in_entry);
          if (valid) {
            const auto& list_ptr_location = row_location + col_offset;
            heap_locations[idx] = Load<data_ptr_t>(list_ptr_location);
            continue;
          }
          not_found.set_index(next_not_found_count++, idx);
        }
        not_found_count = next_not_found_count;
        break;
      }
      case PhysicalType::STRUCT: {
        const auto& struct_layout = layout.GetStructLayout(col_idx);
        if (!struct_layout.AllConstant()) {
          FindHeapPointers(chunk_state, not_found, not_found_count,
                           struct_layout, base_col_offset + col_offset);
        }
        break;
      }
      default:
        break;
    }
  }
}

void TupleDataAllocator::ReleaseOrStoreHandles(TupleDataPinState& pin_state,
                                               TupleDataSegment& segment,
                                               TupleDataChunk& chunk,
                                               bool release_heap) {
  D_ASSERT(this == segment.allocator.get());
  ReleaseOrStoreHandlesInternal(segment, segment.pinned_row_handles,
                                pin_state.row_handles, chunk.row_block_ids,
                                row_blocks, pin_state.properties);
  if (!layout.AllConstant() && release_heap) {
    ReleaseOrStoreHandlesInternal(segment, segment.pinned_heap_handles,
                                  pin_state.heap_handles, chunk.heap_block_ids,
                                  heap_blocks, pin_state.properties);
  }
}

void TupleDataAllocator::ReleaseOrStoreHandles(TupleDataPinState& pin_state,
                                               TupleDataSegment& segment) {
  absl::Mutex dummy_chunk_mutex;
  static TupleDataChunk DUMMY_CHUNK(dummy_chunk_mutex);
  ReleaseOrStoreHandles(pin_state, segment, DUMMY_CHUNK, true);
}

void TupleDataAllocator::ReleaseOrStoreHandlesInternal(
  TupleDataSegment& segment, arena_vector<BufferHandle>& pinned_handles,
  buffer_handle_map_t& handles, const ContinuousIdSet& block_ids,
  arena_vector<TupleDataBlock>& blocks, TupleDataPinProperties properties) {
  bool found_handle;
  do {
    found_handle = false;
    for (auto it = handles.begin(); it != handles.end(); it++) {
      const auto block_id = it->first;
      if (block_ids.Contains(block_id)) {
        // still required: do not release
        continue;
      }
      switch (properties) {
        case TupleDataPinProperties::KEEP_EVERYTHING_PINNED: {
          absl::MutexLock guard(segment.pinned_handles_lock);
          D_ASSERT(blocks.size() == pinned_handles.size());
          pinned_handles[block_id] = std::move(it->second);
          break;
        }
        case TupleDataPinProperties::UNPIN_AFTER_DONE:
        case TupleDataPinProperties::ALREADY_PINNED:
          break;
        case TupleDataPinProperties::DESTROY_AFTER_DONE:
          // Prevent it from being added to the eviction queue
          blocks[block_id].handle->GetMemory().SetDestroyBufferUpon(
            DestroyBufferUpon::UNPIN);
          // Destroy
          blocks[block_id].handle.reset();
          break;
        default:
          D_ASSERT(properties == TupleDataPinProperties::INVALID);
          throw InternalException(
            "Encountered TupleDataPinProperties::INVALID");
      }
      handles.erase(it);
      found_handle = true;
      break;
    }
  } while (found_handle);
}

void TupleDataAllocator::CreateRowBlock(TupleDataSegment& segment,
                                        TupleDataPinState& pin_state) {
  auto block_size = buffer_manager.GetBlockSize();
  auto buffer_handle = buffer_manager.Allocate(context, tag, block_size, false);
  auto block_handle = buffer_handle.GetBlockHandle();
  if (partition_index.IsValid()) {
    block_handle->GetMemory().SetEvictionQueueIndex(
      RadixPartitioning::RadixBits(partition_index.GetIndex()));
  }
  auto block_index = NumericCast<uint32_t>(row_blocks.size());
  row_blocks.emplace_back(std::move(block_handle), block_size);
  segment.pinned_row_handles.resize(row_blocks.size());
  pin_state.row_handles.emplace(block_index, std::move(buffer_handle));
}

void TupleDataAllocator::CreateHeapBlock(TupleDataSegment& segment,
                                         TupleDataPinState& pin_state,
                                         idx_t size) {
  auto buffer_handle = buffer_manager.Allocate(context, tag, size, false);
  auto block_handle = buffer_handle.GetBlockHandle();
  if (partition_index.IsValid()) {
    block_handle->GetMemory().SetEvictionQueueIndex(
      RadixPartitioning::RadixBits(partition_index.GetIndex()));
  }
  auto block_index = NumericCast<uint32_t>(heap_blocks.size());
  heap_blocks.emplace_back(std::move(block_handle), size);
  segment.pinned_heap_handles.resize(heap_blocks.size());
  pin_state.heap_handles.emplace(block_index, std::move(buffer_handle));
}

BufferHandle& TupleDataAllocator::PinRowBlock(TupleDataPinState& pin_state,
                                              const uint32_t row_block_index) {
  auto it = pin_state.row_handles.find(row_block_index);
  if (it == pin_state.row_handles.end()) {
    D_ASSERT(row_block_index < row_blocks.size());
    auto& row_block = row_blocks[row_block_index];
    D_ASSERT(row_block.handle);
    it =
      pin_state.row_handles
        .emplace(row_block_index, buffer_manager.Pin(context, row_block.handle))
        .first;
  }
  return it->second;
}

BufferHandle& TupleDataAllocator::PinHeapBlock(
  TupleDataPinState& pin_state, const uint32_t heap_block_index) {
  auto it = pin_state.heap_handles.find(heap_block_index);
  if (it == pin_state.heap_handles.end()) {
    D_ASSERT(heap_block_index < heap_blocks.size());
    auto& heap_block = heap_blocks[heap_block_index];
    D_ASSERT(heap_block.handle);
    it = pin_state.heap_handles
           .emplace(heap_block_index,
                    buffer_manager.Pin(context, heap_block.handle))
           .first;
  }
  return it->second;
}

data_ptr_t TupleDataAllocator::GetRowPointer(TupleDataPinState& pin_state,
                                             const TupleDataChunkPart& part) {
  D_ASSERT(part.row_block_index < row_blocks.size());
  D_ASSERT(part.row_block_offset + part.count * layout.GetRowWidth() <=
           row_blocks[part.row_block_index].size);
  return PinRowBlock(pin_state, part.row_block_index).GetDataMutable() +
         part.row_block_offset;
}

data_ptr_t TupleDataAllocator::GetBaseHeapPointer(
  TupleDataPinState& pin_state, const TupleDataChunkPart& part) {
  D_ASSERT(part.heap_block_index < heap_blocks.size());
  D_ASSERT(part.heap_block_offset + part.total_heap_size <=
           heap_blocks[part.heap_block_index].size);
  return PinHeapBlock(pin_state, part.heap_block_index).GetDataMutable();
}

}  // namespace duckdb
