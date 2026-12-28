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

#include "iresearch/function/window/window_collection.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// WindowCollection
//===--------------------------------------------------------------------===//
WindowCollection::WindowCollection(BufferManager& buffer_manager, idx_t count,
                                   const std::vector<LogicalType>& types)
  : all_valids(types.size()),
    types(types),
    count(count),
    buffer_manager(buffer_manager) {
  validities.resize(types.size());

  // Atomic vectors can't be constructed with a given value
  for (auto& all_valid : all_valids) {
    all_valid = true;
  }
}

void WindowCollection::Reference(const ColumnDataCollection& rows,
                                 std::vector<column_t> column_ids) {
  D_ASSERT(column_ids.size() == types.size());
  inputs = rows;
  input_ids = std::move(column_ids);
}

std::vector<column_t> WindowCollection::InputIds(
  const std::vector<column_t>& column_ids) const {
  if (!IsReference()) {
    return column_ids;
  }
  std::vector<column_t> result;
  result.reserve(column_ids.size());
  for (const auto col_idx : column_ids) {
    result.emplace_back(input_ids[col_idx]);
  }
  return result;
}

void WindowCollection::RecordNulls(const DataChunk& chunk) {
  for (column_t col_idx = 0; col_idx < chunk.ColumnCount(); ++col_idx) {
    if (all_valids[col_idx] && chunk.data[col_idx].Validity().CanHaveNull()) {
      all_valids[col_idx] = false;
    }
  }
}

void WindowCollection::GetCollection(idx_t row_idx,
                                     ColumnDataCollectionSpec& spec) {
  if (spec.second && row_idx == spec.first + spec.second->Count()) {
    return;
  }

  absl::MutexLock collection_guard(lock);

  auto collection =
    std::make_unique<ColumnDataCollection>(buffer_manager, types);
  spec = {row_idx, collection.get()};
  Range probe{row_idx, collections.size()};
  auto i = absl::c_upper_bound(ranges, probe);
  ranges.insert(i, probe);
  collections.emplace_back(std::move(collection));
}

void WindowCollection::Combine(const ColumnSet& validity_cols) {
  absl::MutexLock collection_guard(lock);

  // If there are no columns (COUNT(*)) then this is a NOP
  if (types.empty() || combined) {
    return;
  }
  combined = true;

  if (!IsReference()) {
    // If there are columns, we should have data
    D_ASSERT(!collections.empty());
    D_ASSERT(!ranges.empty());

    appended = std::make_unique<ColumnDataCollection>(buffer_manager, types);
    for (auto& range : ranges) {
      appended->Combine(*collections[range.second]);
    }
    collections.clear();
    ranges.clear();
    inputs = *appended;
  }

  // Find all columns with NULLs
  for (const auto col_idx : validity_cols) {
    if (!all_valids[col_idx]) {
      nullable_ids.emplace_back(col_idx);
      validities[col_idx].Initialize(count);
    }
  }
}

void WindowCollection::CopyValidity(const idx_t task, const idx_t tasks) {
  if (nullable_ids.empty()) {
    return;
  }
  const auto begin_of = [&](const idx_t i) {
    return i == tasks ? count
                      : AlignValueFloor<idx_t, ValidityMask::BITS_PER_VALUE>(
                          i * count / tasks);
  };
  WindowCursor cursor(*this, nullable_ids);
  const auto end = begin_of(task + 1);
  for (auto row = begin_of(task); row < end;) {
    const auto offset = cursor.Seek(row);
    const auto rows = std::min<idx_t>(end - row, cursor.chunk.size() - offset);
    for (idx_t i = 0; i < nullable_ids.size(); ++i) {
      validities[nullable_ids[i]].SliceInPlace(
        FlatVector::Validity(cursor.chunk.data[i]), row, offset, rows);
    }
    row += rows;
  }
}

WindowBuilder::WindowBuilder(WindowCollection& collection)
  : collection(collection) {}

void WindowBuilder::Sink(DataChunk& chunk, idx_t input_idx) {
  // Check whether we need a a new collection
  if (!sink.second || input_idx < sink.first ||
      sink.first + sink.second->Count() < input_idx) {
    collection.GetCollection(input_idx, sink);
    D_ASSERT(sink.second);
    sink.second->InitializeAppend(appender);
  }
  sink.second->Append(appender, chunk);

  collection.RecordNulls(chunk);
}

WindowCursor::WindowCursor(const WindowCollection& paged,
                           std::vector<column_t> column_ids_p)
  : paged(paged), column_ids(std::move(column_ids_p)) {
  D_ASSERT(paged.collections.empty());
  D_ASSERT(paged.ranges.empty());
  if (column_ids.empty()) {
    // For things like COUNT(*) set the state up to contain the whole range
    state.segment_index = 0;
    state.chunk_index = 0;
    state.current_row_index = 0;
    state.next_row_index = paged.size();
    state.properties = ColumnDataScanProperties::ALLOW_ZERO_COPY;
    chunk.SetChildCardinality(state.next_row_index);
    return;
  } else if (chunk.data.empty()) {
    auto& inputs = paged.inputs;
    D_ASSERT(inputs.get());
    inputs->InitializeScan(state, paged.InputIds(column_ids));
    inputs->InitializeScanChunk(state, chunk);
  }
}

WindowCursor::WindowCursor(const WindowCollection& paged, column_t col_idx)
  : WindowCursor(paged, std::vector<column_t>(1, col_idx)) {}

void WindowCursor::CopyRows(const idx_t col_idx, const idx_t* rows,
                            const idx_t count, Vector& target) {
  D_ASSERT(chunk.ColumnCount() > col_idx);
  D_ASSERT(count <= STANDARD_VECTOR_SIZE);
  if (!copied.IsSet()) {
    copied.Initialize(STANDARD_VECTOR_SIZE);
  }
  for (idx_t i = 0; i < count;) {
    if (rows[i] == DConstants::INVALID_INDEX) {
      ++i;
      continue;
    }
    Seek(rows[i]);
    const auto target_offset = i;
    idx_t n = 0;
    for (; i < count && RowIsVisible(rows[i]); ++i) {
      copied.set_index(n++, RowOffset(rows[i]));
    }
    VectorOperations::Copy(chunk.data[col_idx], target, copied, n, 0,
                           target_offset);
  }
}

LogicalType WindowCollectionChunkScanner::PrefixStructType(column_t end,
                                                           column_t begin) {
  child_list_t<LogicalType> partition_children;
  for (auto c = begin; c < end; ++c) {
    partition_children.emplace_back(Identifier(absl::StrCat(c)),
                                    chunk.data[c].GetType());
  }
  // For single children, don;t build a struct - compare will be slow
  if (partition_children.size() == 1) {
    return partition_children[0].second;
  }
  return LogicalType::STRUCT(partition_children);
}

void WindowCollectionChunkScanner::ReferenceStructColumns(DataChunk& chunk,
                                                          Vector& vec,
                                                          column_t end,
                                                          column_t begin) {
  // Check for single column
  const auto width = end - begin;
  if (width == 1) {
    vec.Reference(chunk.data[begin]);
    return;
  }

  auto& entries = StructVector::GetEntries(vec);
  D_ASSERT(width == entries.size());
  for (column_t i = 0; i < entries.size(); ++i) {
    entries[i].Reference(chunk.data[begin + i]);
  }
}

}  // namespace duckdb
