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

#include "iresearch/common/types/row/tuple_data_collection.hpp"

#include <absl/algorithm/container.h>

#include <span>

#include "iresearch/common/printer.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/common/types/row/tuple_data_allocator.hpp"
#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/parallel_destroy_task.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/dispatch.hpp"

namespace duckdb {

using ValidityBytes = TupleDataLayout::ValidityBytes;

TupleDataCollection::TupleDataCollection(
  BufferManager& buffer_manager, std::shared_ptr<TupleDataLayout> layout_ptr_p,
  MemoryTag tag_p, std::shared_ptr<ArenaAllocator> stl_allocator_p,
  QueryContext context)
  : scheduler(irs::Runtime::Get().Scheduler()),
    stl_allocator(stl_allocator_p ? std::move(stl_allocator_p)
                                  : std::make_shared<ArenaAllocator>(
                                      buffer_manager.GetBufferAllocator())),
    layout_ptr(std::move(layout_ptr_p)),
    layout(*layout_ptr),
    tag(tag_p),
    allocator(std::make_shared<TupleDataAllocator>(
      buffer_manager, layout_ptr, tag, stl_allocator, context)),
    segments(*stl_allocator),
    scatter_functions(*stl_allocator),
    gather_functions(*stl_allocator) {
  Initialize();
}

TupleDataCollection::TupleDataCollection(
  ClientContext& context, std::shared_ptr<TupleDataLayout> layout_ptr,
  MemoryTag tag, std::shared_ptr<ArenaAllocator> stl_allocator)
  : TupleDataCollection(BufferManager::GetBufferManager(context),
                        std::move(layout_ptr), tag, std::move(stl_allocator),
                        context) {}

TupleDataCollection::~TupleDataCollection() {
  static constexpr idx_t PARALLEL_DESTROY_THRESHOLD = 1048576;
  if (count > PARALLEL_DESTROY_THRESHOLD) {
    ParallelDestroyTask<decltype(segments)>::Schedule(scheduler, segments);
  }
}

void TupleDataCollection::Initialize() {
  D_ASSERT(!layout.GetTypes().empty());
  if (TuplesPerBlock() == 0) {
    throw NotImplementedException(
      "Too many columns: tuple width exceeds block size of %llu",
      allocator->GetBufferManager().GetBlockSize());
  }
  this->count = 0;
  this->data_size = 0;
  if (layout.IsSortKeyLayout()) {
    scatter_functions.emplace_back(
      GetSortKeyScatterFunction(layout.GetTypes()[0], layout.GetSortKeyType()));
    gather_functions.emplace_back(
      GetSortKeyGatherFunction(layout.GetTypes()[0], layout.GetSortKeyType()));
  } else {
    scatter_functions.reserve(layout.ColumnCount());
    gather_functions.reserve(layout.ColumnCount());
    for (idx_t col_idx = 0; col_idx < layout.ColumnCount(); col_idx++) {
      auto& type = layout.GetTypes()[col_idx];
      scatter_functions.emplace_back(GetScatterFunction(type));
      gather_functions.emplace_back(GetGatherFunction(type));
    }
  }
}

std::unique_ptr<TupleDataCollection> TupleDataCollection::CreateUnique() const {
  return std::make_unique<TupleDataCollection>(allocator->GetBufferManager(),
                                               layout_ptr, tag, nullptr,
                                               allocator->GetContext());
}

void GetAllColumnIDsInternal(std::vector<column_t>& column_ids,
                             const idx_t column_count) {
  column_ids.reserve(column_count);
  for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
    column_ids.emplace_back(col_idx);
  }
}

void TupleDataCollection::GetAllColumnIDs(std::vector<column_t>& column_ids) {
  GetAllColumnIDsInternal(column_ids, layout.ColumnCount());
}

std::shared_ptr<TupleDataLayout> TupleDataCollection::GetLayoutPtr() const {
  return layout_ptr;
}

const TupleDataLayout& TupleDataCollection::GetLayout() const { return layout; }

idx_t TupleDataCollection::TuplesPerBlock() const {
  return allocator->GetBufferManager().GetBlockSize() / layout.GetRowWidth();
}

const idx_t& TupleDataCollection::Count() const { return count; }

idx_t TupleDataCollection::ChunkCount() const {
  idx_t total_chunk_count = 0;
  for (const auto& segment : segments) {
    total_chunk_count += segment->ChunkCount();
  }
  return total_chunk_count;
}

idx_t TupleDataCollection::SizeInBytes() const {
  return data_size + stl_allocator->AllocationSize();
}

idx_t TupleDataCollection::GetBlockAllocationSize() const {
  if (segments.empty() || (segments.size() == 1 && segments[0] &&
                           segments[0]->allocator == allocator)) {
    return allocator->GetBlockAllocationSize();
  }
  reference_set_t<TupleDataAllocator> allocators;
  allocators.insert(*allocator);
  for (const auto& segment : segments) {
    if (segment) {
      allocators.insert(*segment->allocator);
    }
  }
  idx_t result = 0;
  for (auto& entry : allocators) {
    result += entry.get().GetBlockAllocationSize();
  }
  return result;
}

void TupleDataCollection::Unpin() {
  for (auto& segment : segments) {
    segment->Unpin();
  }
}

void TupleDataCollection::SetPartitionIndex(const idx_t index) {
  D_ASSERT(!partition_index.IsValid());
  D_ASSERT(Count() == 0);
  partition_index = index;
  allocator->SetPartitionIndex(index);
}

std::vector<std::pair<idx_t, idx_t>>
TupleDataCollection::GetChunkRangesForPartition(
  const idx_t partition_idx) const {
  idx_t chunk_idx_start = 0;
  std::vector<std::pair<idx_t, idx_t>> chunk_ranges;
  for (const auto& segment : segments) {
    const idx_t segment_partition_idx = segment->allocator->GetPartitionIndex();
    if (partition_idx == segment_partition_idx) {
      chunk_ranges.emplace_back(chunk_idx_start,
                                chunk_idx_start + segment->ChunkCount());
    }
    chunk_idx_start += segment->ChunkCount();
  }
  return chunk_ranges;
}

std::vector<data_ptr_t> TupleDataCollection::GetRowBlockPointers() {
  D_ASSERT(segments.size() == 1);
  auto& segment = *segments[0];
  std::vector<data_ptr_t> result;
  result.reserve(segment.pinned_row_handles.size());
  for (auto& pinned_row_handle : segment.pinned_row_handles) {
    result.emplace_back(pinned_row_handle.GetDataMutable());
  }
  return result;
}

void TupleDataCollection::DestroyChunks(const idx_t chunk_idx_begin,
                                        const idx_t chunk_idx_end) {
  D_ASSERT(segments.size() == 1);  // Assume 1 segment for now (multi-segment
                                   // destroys can be implemented if needed)
  D_ASSERT(chunk_idx_begin <= chunk_idx_end && chunk_idx_end <= ChunkCount());
  auto& segment = *segments[0];
  auto& chunk_begin = *segment.chunks[chunk_idx_begin];

  const auto row_block_begin = chunk_begin.row_block_ids.Start();
  if (chunk_idx_end == ChunkCount()) {
    segment.allocator->DestroyRowBlocks(row_block_begin,
                                        segment.allocator->RowBlockCount());
  } else {
    auto& chunk_end = *segment.chunks[chunk_idx_end];
    const auto row_block_end = chunk_end.row_block_ids.Start();
    segment.allocator->DestroyRowBlocks(row_block_begin, row_block_end);
  }

  if (!layout.AllConstant()) {
    if (chunk_begin.heap_block_ids.Empty()) {
      return;
    }
    const auto heap_block_begin = chunk_begin.heap_block_ids.Start();
    if (chunk_idx_end == ChunkCount()) {
      segment.allocator->DestroyHeapBlocks(heap_block_begin,
                                           segment.allocator->HeapBlockCount());
    } else {
      auto& chunk_end = *segment.chunks[chunk_idx_end];
      if (chunk_end.heap_block_ids.Empty()) {
        return;
      }
      const auto heap_block_end = chunk_end.heap_block_ids.Start();
      segment.allocator->DestroyHeapBlocks(heap_block_begin, heap_block_end);
    }
  }
}

void TupleDataCollection::RemoveFirstChunks(idx_t chunk_count) {
  D_ASSERT(chunk_count <= ChunkCount());
  for (idx_t segment_idx = 0; chunk_count != 0; segment_idx++) {
    auto& segment = *segments[segment_idx];
    const auto remove_count = std::min(chunk_count, segment.ChunkCount());
    for (idx_t chunk_idx = 0; chunk_idx < remove_count; chunk_idx++) {
      const auto& chunk = *segment.chunks[chunk_idx];
      auto chunk_size = chunk.count * layout.GetRowWidth();
      if (!layout.AllConstant()) {
        for (auto part_id = chunk.part_ids.Start();
             part_id < chunk.part_ids.End(); part_id++) {
          chunk_size += segment.chunk_parts[part_id]->total_heap_size;
        }
      }
      segment.count -= chunk.count;
      segment.data_size -= chunk_size;
      count -= chunk.count;
      data_size -= chunk_size;
    }
    segment.chunks.erase(
      segment.chunks.begin(),
      segment.chunks.begin() + NumericCast<int64_t>(remove_count));
    chunk_count -= remove_count;
  }
}

// LCOV_EXCL_START
void VerifyAppendColumns(const TupleDataLayout& layout,
                         const std::vector<column_t>& column_ids) {
#ifdef D_ASSERT_IS_ENABLED
  for (idx_t col_idx = 0; col_idx < layout.ColumnCount(); col_idx++) {
    if (absl::c_linear_search(column_ids, col_idx)) {
      continue;
    }
    // This column will not be appended in the first go - verify that it is
    // fixed-size - we cannot resize heap after
    const auto physical_type = layout.GetTypes()[col_idx].InternalType();
    D_ASSERT(physical_type != PhysicalType::VARCHAR &&
             physical_type != PhysicalType::LIST &&
             physical_type != PhysicalType::ARRAY);
    if (physical_type == PhysicalType::STRUCT) {
      const auto& struct_layout = layout.GetStructLayout(col_idx);
      std::vector<column_t> struct_column_ids;
      struct_column_ids.reserve(struct_layout.ColumnCount());
      for (idx_t struct_col_idx = 0;
           struct_col_idx < struct_layout.ColumnCount(); struct_col_idx++) {
        struct_column_ids.emplace_back(struct_col_idx);
      }
      VerifyAppendColumns(struct_layout, struct_column_ids);
    }
  }
#endif
}
// LCOV_EXCL_STOP

void TupleDataCollection::InitializeAppend(TupleDataAppendState& append_state,
                                           TupleDataPinProperties properties) {
  std::vector<column_t> column_ids;
  GetAllColumnIDs(column_ids);
  InitializeAppend(append_state, std::move(column_ids), properties);
}

void TupleDataCollection::InitializeAppend(TupleDataAppendState& append_state,
                                           std::vector<column_t> column_ids,
                                           TupleDataPinProperties properties) {
  VerifyAppendColumns(layout, column_ids);
  InitializeAppend(append_state.pin_state, properties);
  InitializeChunkState(append_state.chunk_state, std::move(column_ids));
}

void TupleDataCollection::InitializeAppend(TupleDataPinState& pin_state,
                                           TupleDataPinProperties properties) {
  pin_state.properties = properties;
  if (segments.empty()) {
    segments.emplace_back(stl_allocator->MakePtr<TupleDataSegment>(allocator));
  }
}

static void InitializeVectorFormat(
  std::vector<TupleDataVectorFormat>& vector_data,
  const std::vector<LogicalType>& types) {
  vector_data.resize(types.size());
  for (idx_t col_idx = 0; col_idx < types.size(); col_idx++) {
    const auto& type = types[col_idx];
    switch (type.InternalType()) {
      case PhysicalType::STRUCT: {
        const auto& child_list = StructType::GetChildTypes(type);
        std::vector<LogicalType> child_types;
        child_types.reserve(child_list.size());
        for (const auto& child_entry : child_list) {
          child_types.emplace_back(child_entry.second);
        }
        InitializeVectorFormat(vector_data[col_idx].children, child_types);
        break;
      }
      case PhysicalType::LIST:
        InitializeVectorFormat(vector_data[col_idx].children,
                               {ListType::GetChildType(type)});
        break;
      case PhysicalType::ARRAY:
        InitializeVectorFormat(vector_data[col_idx].children,
                               {ArrayType::GetChildType(type)});
        break;
      default:
        break;
    }
  }
}

void TupleDataCollection::InitializeChunkState(
  TupleDataChunkState& chunk_state, std::vector<column_t> column_ids) {
  TupleDataCollection::InitializeChunkState(chunk_state, layout.GetTypes(),
                                            std::move(column_ids));
}

void TupleDataCollection::InitializeChunkState(
  TupleDataChunkState& chunk_state, const std::vector<LogicalType>& types,
  std::vector<column_t> column_ids) {
  if (column_ids.empty()) {
    GetAllColumnIDsInternal(column_ids, types.size());
  }
  InitializeVectorFormat(chunk_state.vector_data, types);

  chunk_state.cached_cast_vectors.clear();
  chunk_state.cached_cast_vector_cache.clear();
  for (auto& col : column_ids) {
    auto& type = types[col];
    if (TypeVisitor::Contains(type, LogicalTypeId::ARRAY)) {
      auto cast_type = ArrayType::ConvertToList(type);
      chunk_state.cached_cast_vector_cache.push_back(
        std::make_unique<VectorCache>(Allocator::DefaultAllocator(),
                                      cast_type));
      chunk_state.cached_cast_vectors.push_back(
        std::make_unique<Vector>(*chunk_state.cached_cast_vector_cache.back()));
    } else {
      chunk_state.cached_cast_vectors.emplace_back();
      chunk_state.cached_cast_vector_cache.emplace_back();
    }
  }

  chunk_state.column_ids = std::move(column_ids);
}

void TupleDataCollection::Append(TupleDataAppendState& append_state,
                                 DataChunk& new_chunk,
                                 const SelectionVector& append_sel,
                                 const idx_t append_count) {
  TupleDataCollection::ToUnifiedFormat(append_state.chunk_state, new_chunk);
  AppendUnified(append_state, new_chunk, append_sel, append_count);
}

void TupleDataCollection::AppendUnified(TupleDataAppendState& append_state,
                                        DataChunk& new_chunk,
                                        const SelectionVector& append_sel,
                                        const idx_t append_count) {
  const idx_t actual_append_count =
    append_count == DConstants::INVALID_INDEX ? new_chunk.size() : append_count;
  if (actual_append_count == 0) {
    return;
  }

  auto& chunk_state = append_state.chunk_state;
  if (!layout.AllConstant()) {
    if (layout.IsSortKeyLayout()) {
      TupleDataCollection::SortKeyComputeHeapSizes(
        chunk_state, new_chunk, append_sel, actual_append_count,
        layout.GetSortKeyType());
    } else {
      TupleDataCollection::ComputeHeapSizes(chunk_state, new_chunk, append_sel,
                                            actual_append_count);
    }
  }

  TakeRows(append_state, actual_append_count);
  Scatter(chunk_state, new_chunk, append_sel, actual_append_count);
  CommitCursor(append_state.cursor);
}

static inline void ToUnifiedFormatInternal(TupleDataVectorFormat& format,
                                           const Vector& vector) {
  vector.ToUnifiedFormat(format.unified);
  format.original_sel = format.unified.sel;
  format.original_owned_sel.Initialize(format.unified.owned_sel);
  switch (vector.GetType().InternalType()) {
    case PhysicalType::STRUCT: {
      auto& entries = StructVector::GetEntries(vector);
      D_ASSERT(format.children.size() == entries.size());
      for (idx_t struct_col_idx = 0; struct_col_idx < entries.size();
           struct_col_idx++) {
        ToUnifiedFormatInternal(format.children[struct_col_idx],
                                entries[struct_col_idx]);
      }
      break;
    }
    case PhysicalType::LIST:
      D_ASSERT(format.children.size() == 1);
      ToUnifiedFormatInternal(format.children[0], ListVector::GetChild(vector));
      break;
    case PhysicalType::ARRAY: {
      D_ASSERT(format.children.size() == 1);

      // For arrays, we cheat a bit and pretend that they are lists by creating
      // and assigning list_entry_t's to the vector This allows us to reuse all
      // the list serialization functions for array types too.
      auto array_size = ArrayType::GetSize(vector.GetType());

      // How many list_entry_t's do we need to cover the whole child array?
      // Make sure we round up so its all covered
      auto child_array_total_size = ArrayVector::GetTotalSize(vector);
      auto list_entry_t_count =
        std::max((child_array_total_size + array_size) / array_size,
                 format.unified.validity.Capacity());

      // Create list entries!
      format.array_list_entries =
        std::make_unique_for_overwrite<list_entry_t[]>(list_entry_t_count);
      for (idx_t i = 0; i < list_entry_t_count; i++) {
        format.array_list_entries[i].length = array_size;
        format.array_list_entries[i].offset = i * array_size;
      }
      format.unified.data =
        reinterpret_cast<data_ptr_t>(format.array_list_entries.get());

      ToUnifiedFormatInternal(format.children[0],
                              ArrayVector::GetChild(vector));
      break;
    }
    default:
      break;
  }
}

void TupleDataCollection::ToUnifiedFormat(TupleDataChunkState& chunk_state,
                                          DataChunk& new_chunk) {
  D_ASSERT(chunk_state.vector_data.size() >=
           chunk_state.column_ids.size());  // Needs InitializeAppend
  for (const auto& col_idx : chunk_state.column_ids) {
    ToUnifiedFormatInternal(chunk_state.vector_data[col_idx],
                            new_chunk.data[col_idx]);
  }
}

idx_t TupleDataCollection::TotalHeapSize(const TupleDataLayout& layout,
                                         const idx_t heap_sizes[],
                                         const idx_t count) {
  if (layout.AllConstant()) {
    return 0;
  }
  return absl::c_accumulate(std::span(heap_sizes, count), idx_t(0));
}

void TupleDataCollection::TakeRows(TupleDataAppendState& append_state,
                                   const idx_t count) {
  ReleasePreviousBlocks(append_state.pin_state);
  const auto advance = [&](const idx_t heap_size) {
    AdvanceCursor(append_state.pin_state, append_state.cursor, heap_size);
  };
  auto& cursor = append_state.cursor;
  auto& chunk_state = append_state.chunk_state;
  const auto rows =
    FlatVector::GetDataMutable<data_ptr_t>(chunk_state.row_locations);
  const auto heaps =
    FlatVector::GetDataMutable<data_ptr_t>(chunk_state.heap_locations);
  const auto heap_sizes = FlatVector::GetData<idx_t>(chunk_state.heap_sizes);
  irs::Resolve(TotalHeapSize(layout, heap_sizes, count) != 0,
               [&]<bool HEAP> IRS_FORCE_INLINE {
                 irs::Resolve(layout.HasDestructor(),
                              [&]<bool DESTRUCTOR> IRS_FORCE_INLINE {
                                TakeContiguousRows<HEAP, DESTRUCTOR>(
                                  layout, cursor, rows, heaps, heap_sizes,
                                  count, advance);
                              });
               });
  FlatVector::SetSize(chunk_state.row_locations, count_t(count));
}

void TupleDataCollection::CommitCursor(TupleDataCursor& cursor) {
  if (cursor.rows.Uncommitted() == 0) {
    D_ASSERT(cursor.heap.Uncommitted() == 0);
    return;
  }
  const auto bytes = cursor.UncommittedBytes();
  auto& segment = *segments.back();
  count += segment.allocator->CommitCursor(segment, cursor);
  data_size += bytes;
  Verify();
}

void TupleDataCollection::AdvanceCursor(TupleDataPinState& pin_state,
                                        TupleDataCursor& cursor,
                                        const idx_t heap_size) {
  if (segments.empty()) {
    segments.emplace_back(stl_allocator->MakePtr<TupleDataSegment>(allocator));
  }
  CommitCursor(cursor);
  auto& segment = *segments.back();
  segment.allocator->AdvanceCursor(segment, pin_state, cursor, heap_size);
}

void TupleDataCollection::ReleasePreviousBlocks(TupleDataPinState& pin_state) {
  if (!segments.empty()) {
    auto& segment = *segments.back();
    segment.allocator->ReleasePreviousBlocks(pin_state, segment);
  }
}

void TupleDataCollection::FinishAppend(TupleDataPinState& pin_state,
                                       TupleDataCursor& cursor) {
  CommitCursor(cursor);
  if (!segments.empty()) {
    FinalizePinState(pin_state, *segments.back());
  }
  cursor = TupleDataCursor();
}

void TupleDataCollection::FinishAppend(TupleDataAppendState& append_state) {
  FinishAppend(append_state.pin_state, append_state.cursor);
}

// LCOV_EXCL_START
void VerifyHeapSizes(const data_ptr_t source_locations[],
                     const idx_t heap_sizes[],
                     const SelectionVector& append_sel,
                     const idx_t append_count, const idx_t heap_size_offset) {
#ifdef D_ASSERT_IS_ENABLED
  for (idx_t i = 0; i < append_count; i++) {
    auto idx = append_sel.get_index(i);
    const auto stored_heap_size =
      Load<idx_t>(source_locations[idx] + heap_size_offset);
    D_ASSERT(stored_heap_size == heap_sizes[idx]);
  }
#endif
}
// LCOV_EXCL_STOP

void TupleDataCollection::CopyRows(TupleDataChunkState& chunk_state,
                                   TupleDataChunkState& input,
                                   const SelectionVector& append_sel,
                                   const idx_t append_count) const {
  const auto source_locations =
    FlatVector::GetData<data_ptr_t>(input.row_locations);
  const auto target_locations =
    FlatVector::GetData<data_ptr_t>(chunk_state.row_locations);

  // Copy rows
  const auto row_width = layout.GetRowWidth();
  if (append_sel.IsSet()) {
    for (idx_t i = 0; i < append_count; i++) {
      const auto idx = append_sel[i];
      memcpy(target_locations[i], source_locations[idx], row_width);
    }
  } else {
    for (idx_t i = 0; i < append_count; i++) {
      memcpy(target_locations[i], source_locations[i], row_width);
    }
  }

  // Copy heap if we need to
  if (!layout.AllConstant()) {
    const auto source_heap_locations =
      FlatVector::GetData<data_ptr_t>(input.heap_locations);
    const auto target_heap_locations =
      FlatVector::GetData<data_ptr_t>(chunk_state.heap_locations);
    const auto heap_sizes = FlatVector::GetData<idx_t>(input.heap_sizes);
    VerifyHeapSizes(source_locations, heap_sizes, append_sel, append_count,
                    layout.GetHeapSizeOffset());

    // Check if we need to copy anything at all
    idx_t total_heap_size = 0;
    if (!append_sel.IsSet()) {
      // Fast path
      for (idx_t i = 0; i < append_count; i++) {
        total_heap_size += heap_sizes[i];
      }
    } else {
      for (idx_t i = 0; i < append_count; i++) {
        auto idx = append_sel.get_index(i);
        total_heap_size += heap_sizes[idx];
      }
    }
    if (total_heap_size == 0) {
      return;
    }

    // Copy heap
    if (!append_sel.IsSet()) {
      // Fast path
      for (idx_t i = 0; i < append_count; i++) {
        if (heap_sizes[i] > 0) {
          memcpy(target_heap_locations[i], source_heap_locations[i],
                 heap_sizes[i]);
        }
      }
    } else {
      for (idx_t i = 0; i < append_count; i++) {
        auto idx = append_sel.get_index(i);
        if (heap_sizes[idx] > 0) {
          memcpy(target_heap_locations[i], source_heap_locations[idx],
                 heap_sizes[idx]);
        }
      }
    }

    // Recompute pointers after copying the data
    TupleDataAllocator::RecomputeHeapPointers(
      input.heap_locations, append_sel, target_locations,
      chunk_state.heap_locations, 0, append_count, layout, 0);
  }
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

void TupleDataCollection::ComputeStringHeapSizes(
  TupleDataChunkState& chunk_state, const idx_t count) const {
  const auto heap_sizes =
    FlatVector::GetDataMutable<idx_t>(chunk_state.heap_sizes);
  absl::c_fill(std::span(heap_sizes, count), idx_t(0));
  VisitLongStrings(
    layout, FlatVector::GetData<data_ptr_t>(chunk_state.row_locations), count,
    [&](const idx_t row, data_ptr_t, const string_t& value) {
      heap_sizes[row] += value.GetSize();
    });
}

void TupleDataCollection::CopyRowsAndStrings(TupleDataChunkState& chunk_state,
                                             const TupleDataChunkState& input,
                                             const idx_t count) const {
  const auto sources = FlatVector::GetData<data_ptr_t>(input.row_locations);
  const auto heap_sizes = FlatVector::GetData<idx_t>(input.heap_sizes);
  const auto targets =
    FlatVector::GetData<data_ptr_t>(chunk_state.row_locations);
  const auto heaps =
    FlatVector::GetDataMutable<data_ptr_t>(chunk_state.heap_locations);
  for (idx_t i = 0; i < count; i++) {
    memcpy(targets[i], sources[i], layout.GetRowWidth());
    Store<idx_t>(heap_sizes[i], targets[i] + layout.GetHeapSizeOffset());
  }
  VisitLongStrings(
    layout, targets, count,
    [&](const idx_t row, const data_ptr_t location, const string_t& value) {
      memcpy(heaps[row], value.GetData(), value.GetSize());
      Store<data_ptr_t>(heaps[row], location + string_t::HEADER_SIZE);
      heaps[row] += value.GetSize();
    });
}

void TupleDataCollection::FindHeapPointers(TupleDataChunkState& chunk_state,
                                           const idx_t chunk_count) const {
  D_ASSERT(!layout.AllConstant());
  const auto row_locations =
    FlatVector::GetData<data_ptr_t>(chunk_state.row_locations);
  const auto heap_sizes =
    FlatVector::GetDataMutable<idx_t>(chunk_state.heap_sizes);

  auto& not_found = chunk_state.utility;
  idx_t not_found_count = 0;

  const auto& heap_size_offset = layout.GetHeapSizeOffset();
  for (idx_t i = 0; i < chunk_count; i++) {
    const auto& row_location = row_locations[i];
    auto& heap_size = heap_sizes[i];

    heap_size = Load<idx_t>(row_location + heap_size_offset);
    if (heap_size != 0) {
      not_found.set_index(not_found_count++, i);
    }
  }

  TupleDataAllocator::FindHeapPointers(chunk_state, not_found, not_found_count,
                                       layout, 0);
}

void TupleDataCollection::Combine(TupleDataCollection& other) {
  if (other.count == 0) {
    return;
  }
  if (this->layout.GetTypes() != other.GetLayout().GetTypes()) {
    throw InternalException(
      "Attempting to combine TupleDataCollection with mismatching types");
  }
  irs::containers::ReserveMore(this->segments, other.segments.size());
  for (auto& other_seg : other.segments) {
    AddSegment(std::move(other_seg));
  }
  other.Reset();
}

void TupleDataCollection::AddSegment(arena_ptr<TupleDataSegment> segment) {
  count += segment->count;
  data_size += segment->data_size;
  segments.emplace_back(std::move(segment));
  Verify();
}

void TupleDataCollection::Reset() {
  count = 0;
  data_size = 0;
  const auto own = absl::c_find_if(segments, [&](const auto& segment) {
    return segment && segment->allocator.get() == allocator.get();
  });
  if (own != segments.end()) {
    if (own != segments.begin()) {
      segments[0] = std::move(*own);
    }
    segments.resize(1);
    segments[0]->Reset();
    allocator->Reset();
    D_ASSERT(segments[0]->count == 0);
    D_ASSERT(segments[0]->chunks.empty());
    D_ASSERT(segments[0]->chunk_parts.empty());
  } else {
    segments.clear();
    allocator = std::make_shared<TupleDataAllocator>(*allocator);
    if (partition_index.IsValid()) {
      allocator->SetPartitionIndex(partition_index.GetIndex());
    }
  }
}

void TupleDataCollection::InitializeChunk(DataChunk& chunk) const {
  chunk.Initialize(allocator->GetAllocator(), layout.GetTypes());
}

void TupleDataCollection::InitializeChunk(
  DataChunk& chunk, const std::vector<column_t>& columns) const {
  std::vector<LogicalType> chunk_types(columns.size());
  // keep the order of the columns
  for (idx_t i = 0; i < columns.size(); i++) {
    auto column_idx = columns[i];
    D_ASSERT(column_idx < layout.ColumnCount());
    chunk_types[i] = layout.GetTypes()[column_idx];
  }
  chunk.Initialize(allocator->GetAllocator(), chunk_types);
}

void TupleDataCollection::InitializeScanChunk(const TupleDataScanState& state,
                                              DataChunk& chunk) const {
  auto& column_ids = state.chunk_state.column_ids;
  D_ASSERT(!column_ids.empty());
  std::vector<LogicalType> chunk_types;
  chunk_types.reserve(column_ids.size());
  for (idx_t i = 0; i < column_ids.size(); i++) {
    auto column_idx = column_ids[i];
    D_ASSERT(column_idx < layout.ColumnCount());
    chunk_types.push_back(layout.GetTypes()[column_idx]);
  }
  chunk.Initialize(allocator->GetAllocator(), chunk_types);
}

void TupleDataCollection::InitializeScan(
  TupleDataScanState& state, TupleDataPinProperties properties) const {
  std::vector<column_t> column_ids;
  column_ids.reserve(layout.ColumnCount());
  for (idx_t i = 0; i < layout.ColumnCount(); i++) {
    column_ids.push_back(i);
  }
  InitializeScan(state, std::move(column_ids), properties);
}

void TupleDataCollection::InitializeScan(
  TupleDataScanState& state, std::vector<column_t> column_ids,
  TupleDataPinProperties properties) const {
  state.Reset();
  state.pin_state.properties = properties;
  state.segment_index = 0;
  state.chunk_index = 0;

  auto& chunk_state = state.chunk_state;

  for (auto& col : column_ids) {
    auto& type = layout.GetTypes()[col];

    if (TypeVisitor::Contains(type, LogicalTypeId::ARRAY)) {
      auto cast_type = ArrayType::ConvertToList(type);
      chunk_state.cached_cast_vector_cache.push_back(
        std::make_unique<VectorCache>(Allocator::DefaultAllocator(),
                                      cast_type));
      chunk_state.cached_cast_vectors.push_back(
        std::make_unique<Vector>(*chunk_state.cached_cast_vector_cache.back()));
    } else {
      chunk_state.cached_cast_vectors.emplace_back();
      chunk_state.cached_cast_vector_cache.emplace_back();
    }
  }

  state.chunk_state.column_ids = std::move(column_ids);
}

void TupleDataCollection::InitializeScan(
  TupleDataParallelScanState& gstate, TupleDataPinProperties properties) const {
  InitializeScan(gstate.scan_state, properties);
}

void TupleDataCollection::InitializeScan(
  TupleDataParallelScanState& state, std::vector<column_t> column_ids,
  TupleDataPinProperties properties) const {
  InitializeScan(state.scan_state, std::move(column_ids), properties);
}

idx_t TupleDataCollection::FetchChunk(
  TupleDataScanState& state, idx_t chunk_idx, bool init_heap,
  optional_ptr<SortKeyPayloadState> sort_key_payload_state) {
  for (idx_t segment_idx = 0; segment_idx < segments.size(); segment_idx++) {
    auto& segment = *segments[segment_idx];
    if (chunk_idx < segment.ChunkCount()) {
      segment.allocator->InitializeChunkState(
        segment, state.pin_state, state.chunk_state, chunk_idx, init_heap,
        sort_key_payload_state);
      return segment.chunks[chunk_idx]->count;
    }
    chunk_idx -= segment.ChunkCount();
  }
  throw InternalException(
    "Chunk index out of in TupleDataCollection::FetchChunk");
}

bool TupleDataCollection::Scan(TupleDataScanState& state, DataChunk& result) {
  const auto segment_index_before = state.segment_index;
  idx_t segment_index;
  idx_t chunk_index;
  if (!NextScanIndex(state, segment_index, chunk_index)) {
    if (!segments.empty()) {
      FinalizePinState(state.pin_state, *segments[segment_index_before]);
    }
    result.SetChildCardinality(0);
    return false;
  }
  if (segment_index_before != DConstants::INVALID_INDEX &&
      segment_index != segment_index_before) {
    FinalizePinState(state.pin_state, *segments[segment_index_before]);
  }
  ScanAtIndex(state.pin_state, state.chunk_state, state.chunk_state.column_ids,
              segment_index, chunk_index, result);
  return true;
}

idx_t TupleDataCollection::NextChunk(TupleDataScanState& state) {
  const auto segment_index_before = state.segment_index;
  idx_t segment_index;
  idx_t chunk_index;
  const auto found = NextScanIndex(state, segment_index, chunk_index);
  if (segment_index_before < segments.size() &&
      (!found || segment_index != segment_index_before)) {
    FinalizePinState(state.pin_state, *segments[segment_index_before]);
  }
  return found ? segments[segment_index]->chunks[chunk_index]->count : 0;
}

void TupleDataCollection::LocateRows(TupleDataScanState& state) {
  D_ASSERT(state.chunk_index != 0);
  auto& segment = *segments[state.segment_index];
  segment.allocator->InitializeChunkState(
    segment, state.pin_state, state.chunk_state, state.chunk_index - 1, false);
}

bool TupleDataCollection::Scan(TupleDataParallelScanState& gstate,
                               TupleDataLocalScanState& lstate,
                               DataChunk& result) {
  lstate.pin_state.properties = gstate.scan_state.pin_state.properties;

  const auto segment_index_before = lstate.segment_index;
  {
    absl::MutexLock guard(gstate.lock);
    if (!NextScanIndex(gstate.scan_state, lstate.segment_index,
                       lstate.chunk_index)) {
      if (!segments.empty()) {
        FinalizePinState(lstate.pin_state, *segments[segment_index_before]);
      }
      result.SetChildCardinality(0);
      return false;
    }
  }
  if (segment_index_before != DConstants::INVALID_INDEX &&
      segment_index_before != lstate.segment_index) {
    FinalizePinState(lstate.pin_state, *segments[lstate.segment_index]);
  }
  ScanAtIndex(lstate.pin_state, lstate.chunk_state,
              gstate.scan_state.chunk_state.column_ids, lstate.segment_index,
              lstate.chunk_index, result);
  return true;
}

idx_t TupleDataCollection::Seek(TupleDataScanState& state,
                                const idx_t target_chunk) {
  D_ASSERT(state.pin_state.properties ==
           TupleDataPinProperties::UNPIN_AFTER_DONE);
  state.pin_state.row_handles.clear();
  state.pin_state.heap_handles.clear();

  // early return for empty collection
  if (segments.empty()) {
    return 0;
  }

  idx_t current_chunk = 0;
  idx_t total_rows = 0;
  for (idx_t seg_idx = 0; seg_idx < segments.size(); seg_idx++) {
    auto& segment = segments[seg_idx];
    idx_t chunk_count = segment->ChunkCount();

    if (current_chunk + chunk_count <= target_chunk) {
      total_rows += segment->count;
      current_chunk += chunk_count;
    } else {
      idx_t chunk_idx_in_segment = target_chunk - current_chunk;
      for (idx_t chunk_idx = 0; chunk_idx < chunk_idx_in_segment; chunk_idx++) {
        total_rows += segment->chunks[chunk_idx]->count;
      }
      current_chunk += chunk_count;

      // reset scan state to target segment
      state.segment_index = seg_idx;
      state.chunk_index = chunk_idx_in_segment;
      break;
    }
  }

  D_ASSERT(target_chunk < current_chunk);
  return total_rows;
}

void TupleDataCollection::FinalizePinState(TupleDataPinState& pin_state,
                                           TupleDataSegment& segment) {
  segment.allocator->ReleaseOrStoreHandles(pin_state, segment);
}

void TupleDataCollection::FinalizePinState(TupleDataPinState& pin_state) {
  D_ASSERT(!segments.empty());
  FinalizePinState(pin_state, *segments.back());
}

bool TupleDataCollection::NextScanIndex(TupleDataScanState& state,
                                        idx_t& segment_index,
                                        idx_t& chunk_index) {
  // Check if we still have segments to scan
  if (state.segment_index >= segments.size()) {
    // No more data left in the scan
    return false;
  }
  // Check within the current segment if we still have chunks to scan
  while (state.chunk_index >= segments[state.segment_index]->ChunkCount()) {
    // Exhausted all chunks for this segment: Move to the next one
    state.segment_index++;
    state.chunk_index = 0;
    if (state.segment_index >= segments.size()) {
      return false;
    }
  }
  segment_index = state.segment_index;
  chunk_index = state.chunk_index++;
  return true;
}
void TupleDataCollection::ScanAtIndex(TupleDataPinState& pin_state,
                                      TupleDataChunkState& chunk_state,
                                      const std::vector<column_t>& column_ids,
                                      idx_t segment_index, idx_t chunk_index,
                                      DataChunk& result) {
  auto& segment = *segments[segment_index];
  const auto& chunk = *segment.chunks[chunk_index];
  segment.allocator->InitializeChunkState(segment, pin_state, chunk_state,
                                          chunk_index, false);
  result.Reset();

  ResetCachedCastVectors(chunk_state, column_ids);
  Gather(chunk_state.row_locations, *FlatVector::IncrementalSelectionVector(),
         chunk.count, column_ids, result,
         *FlatVector::IncrementalSelectionVector(),
         chunk_state.cached_cast_vectors);
  result.SetChildCardinality(chunk.count);
}

void TupleDataCollection::ResetCachedCastVectors(
  TupleDataChunkState& chunk_state, const std::vector<column_t>& column_ids) {
  for (idx_t i = 0; i < column_ids.size(); i++) {
    if (chunk_state.cached_cast_vectors[i]) {
      chunk_state.cached_cast_vectors[i]->ResetFromCache(
        *chunk_state.cached_cast_vector_cache[i]);
    }
  }
}

void TupleDataCollection::Verify() const {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  idx_t total_count = 0;
  idx_t total_size = 0;
  for (const auto& segment : segments) {
    segment->Verify();
    total_count += segment->count;
    total_size += segment->data_size;
  }
  D_ASSERT(total_count == this->count);
  D_ASSERT(total_size == this->data_size);
#endif
}

void TupleDataCollection::VerifyEverythingPinned() const {
#ifdef D_ASSERT_IS_ENABLED
  for (const auto& segment : segments) {
    segment->VerifyEverythingPinned();
  }
#endif
}
// LCOV_EXCL_STOP

}  // namespace duckdb
