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

#include "server/session/result/batched_data_collection.hpp"

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/system/printer.hpp"

namespace duckdb {

BatchedDataCollection::BatchedDataCollection(
  std::vector<LogicalType> types_p,
  optional_ptr<BufferManager> buffer_manager_p)
  : types(std::move(types_p)), buffer_manager(buffer_manager_p) {}

std::unique_ptr<ColumnDataCollection> BatchedDataCollection::CreateCollection()
  const {
  if (last_collection.collection) {
    return std::make_unique<ColumnDataCollection>(*last_collection.collection);
  }
  if (auto buffers = buffer_manager) {
    return std::make_unique<ColumnDataCollection>(*buffers, types);
  }
  return std::make_unique<ColumnDataCollection>(Allocator::DefaultAllocator(),
                                                types);
}

void BatchedDataCollection::Append(DataChunk& input, idx_t batch_index) {
  D_ASSERT(batch_index != DConstants::INVALID_INDEX);
  optional_ptr<ColumnDataCollection> collection;
  if (last_collection.collection &&
      last_collection.batch_index == batch_index) {
    // we are inserting into the same collection as before: use it directly
    collection = last_collection.collection;
  } else {
    // new collection: check if there is already an entry
    D_ASSERT(data.find(batch_index) == data.end());
    std::unique_ptr<ColumnDataCollection> new_collection = CreateCollection();
    last_collection.collection = new_collection.get();
    last_collection.batch_index = batch_index;
    new_collection->InitializeAppend(last_collection.append_state);
    collection = new_collection.get();
    data.insert(std::make_pair(batch_index, std::move(new_collection)));
  }
  collection->Append(last_collection.append_state, input);
}

void BatchedDataCollection::Merge(BatchedDataCollection& other) {
  for (auto& entry : other.data) {
    if (data.find(entry.first) != data.end()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("BatchedDataCollection::Merge error - batch index ",
                entry.first,
                " is present in both collections. This occurs when batch "
                "indexes are not uniquely distributed over threads"));
    }
    data[entry.first] = std::move(entry.second);
  }
  other.data.clear();
}

void BatchedDataCollection::InitializeScan(
  BatchedChunkScanState& state, const BatchedChunkIteratorRange& range) {
  state.range = range;
  if (state.range.begin == state.range.end) {
    return;
  }
  state.range.begin->second->InitializeScan(state.scan_state);
}

void BatchedDataCollection::InitializeScan(BatchedChunkScanState& state) {
  auto range = BatchRange();
  return InitializeScan(state, range);
}

void BatchedDataCollection::Scan(BatchedChunkScanState& state,
                                 DataChunk& output) {
  while (state.range.begin != state.range.end) {
    // check if there is a chunk remaining in this collection
    auto collection = state.range.begin->second.get();
    collection->Scan(state.scan_state, output);
    if (output.size() > 0) {
      return;
    }
    // there isn't! move to the next collection
    state.range.begin->second.reset();
    state.range.begin++;
    if (state.range.begin == state.range.end) {
      return;
    }
    state.range.begin->second->InitializeScan(state.scan_state);
  }
}

std::unique_ptr<ColumnDataCollection> BatchedDataCollection::FetchCollection() {
  std::unique_ptr<ColumnDataCollection> result;
  for (auto& entry : data) {
    if (!result) {
      result = std::move(entry.second);
    } else {
      result->Combine(*entry.second);
    }
  }
  data.clear();
  if (!result) {
    // empty result
    return CreateCollection();
  }
  return result;
}

idx_t BatchedDataCollection::Count() const {
  idx_t count = 0;
  for (auto& collection : data) {
    count += collection.second->Count();
  }
  return count;
}

BatchedChunkIteratorRange BatchedDataCollection::BatchRange(idx_t begin_idx,
                                                            idx_t end_idx) {
  D_ASSERT(begin_idx < end_idx);
  if (end_idx > data.size()) {
    // Limit the iterator to the end
    end_idx = DConstants::INVALID_INDEX;
  }
  BatchedChunkIteratorRange range;
  range.begin = data.begin();
  std::advance(range.begin, begin_idx);
  if (end_idx == DConstants::INVALID_INDEX) {
    range.end = data.end();
  } else {
    range.end = data.begin();
    std::advance(range.end, end_idx);
  }
  return range;
}

}  // namespace duckdb
