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

#include "iresearch/common/arrow/arrow_wrapper.hpp"

#include "iresearch/common/assert.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

ArrowSchemaWrapper::~ArrowSchemaWrapper() {
  if (arrow_schema.release) {
    arrow_schema.release(&arrow_schema);
    D_ASSERT(!arrow_schema.release);
  }
}

ArrowArrayWrapper::~ArrowArrayWrapper() {
  if (arrow_array.release) {
    arrow_array.release(&arrow_array);
    D_ASSERT(!arrow_array.release);
  }
}

ArrowArrayStreamWrapper::~ArrowArrayStreamWrapper() {
  if (arrow_array_stream.release) {
    arrow_array_stream.release(&arrow_array_stream);
    D_ASSERT(!arrow_array_stream.release);
  }
}

std::shared_ptr<ArrowArrayWrapper> ArrowArrayStreamWrapper::GetNextChunk() {
  auto current_chunk = std::make_shared<ArrowArrayWrapper>();
  if (arrow_array_stream.get_next(
        &arrow_array_stream, &current_chunk->arrow_array)) {  // LCOV_EXCL_START
    throw InvalidInputException("arrow_scan: get_next failed(): %s",
                                GetError());
  }  // LCOV_EXCL_STOP

  return current_chunk;
}

const char* ArrowArrayStreamWrapper::GetError() {  // LCOV_EXCL_START
  return arrow_array_stream.get_last_error(&arrow_array_stream);
}  // LCOV_EXCL_STOP

}  // namespace duckdb
