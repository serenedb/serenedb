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

#include "server/session/result/retained_result_collection.hpp"

#include <magic_enum/magic_enum.hpp>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/session/result/batched_data_collection.hpp"

namespace duckdb {

RetainedResultCollection::~RetainedResultCollection() = default;

//===--------------------------------------------------------------------===//
// ChunkRetainedCollection
//===--------------------------------------------------------------------===//
ChunkRetainedCollection::ChunkRetainedCollection(
  ClientContext& context, const std::vector<LogicalType>& types,
  QueryResultMemoryType memory_type, bool batch_ordered_p)
  : batch_ordered(batch_ordered_p) {
  switch (memory_type) {
    case QueryResultMemoryType::IN_MEMORY:
      if (batch_ordered) {
        batched = std::make_unique<BatchedDataCollection>(types);
      } else {
        collection = std::make_unique<ColumnDataCollection>(
          Allocator::DefaultAllocator(), types);
      }
      break;
    case QueryResultMemoryType::BUFFER_MANAGED:
      // The database's buffer manager, because the result can outlive the
      // ClientContext
      if (batch_ordered) {
        batched = std::make_unique<BatchedDataCollection>(
          types, &irs::Runtime::Get().Buffers());
      } else {
        collection = std::make_unique<ColumnDataCollection>(
          irs::Runtime::Get().Buffers(), types);
      }
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("ChunkRetainedCollection for ",
                              magic_enum::enum_name(memory_type)));
  }
}

ChunkRetainedCollection::ChunkRetainedCollection(
  std::unique_ptr<ColumnDataCollection> collection_p)
  : batch_ordered(false), collection(std::move(collection_p)) {}

ChunkRetainedCollection::~ChunkRetainedCollection() = default;

void ChunkRetainedCollection::Append(DataChunk& chunk, idx_t batch_index) {
  if (batch_ordered) {
    batched->Append(chunk, batch_index);
    return;
  }
  if (!append_initialized) {
    // InitializeAppend adds an empty chunk, which a scan of a combined-only
    // collection would read as its end
    collection->InitializeAppend(append_state);
    append_initialized = true;
  }
  collection->Append(append_state, chunk);
}

void ChunkRetainedCollection::Combine(RetainedResultCollection& local_p) {
  auto& local = downCast<ChunkRetainedCollection>(local_p);
  if (batch_ordered) {
    batched->Merge(*local.batched);
    return;
  }
  collection->Combine(*local.collection);
}

void ChunkRetainedCollection::Finalize() {
  if (batch_ordered) {
    collection = batched->FetchCollection();
    batched.reset();
  }
}

idx_t ChunkRetainedCollection::Count() const {
  if (batch_ordered) {
    return batched ? batched->Count() : collection->Count();
  }
  return collection->Count();
}

ColumnDataCollection& ChunkRetainedCollection::Get() {
  D_ASSERT(collection);
  return *collection;
}

std::unique_ptr<ColumnDataCollection> ChunkRetainedCollection::Take() {
  D_ASSERT(collection);
  return std::move(collection);
}

std::unique_ptr<DataChunk> ChunkRetainedCollection::FetchRaw() {
  D_ASSERT(collection);
  if (scan_exhausted) {
    return nullptr;
  }
  auto result = std::make_unique<DataChunk>();
  collection->InitializeScanChunk(*result);
  if (!scan_initialized) {
    // Disallow zero copy so the chunk is independently usable even after the
    // collection is destroyed
    collection->InitializeScan(scan_state,
                               ColumnDataScanProperties::DISALLOW_ZERO_COPY);
    scan_initialized = true;
  }
  collection->Scan(scan_state, *result);
  if (result->size() == 0) {
    scan_exhausted = true;
    return nullptr;
  }
  return result;
}

}  // namespace duckdb
