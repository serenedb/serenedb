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

#include "iresearch/io/buffer/block_size.hpp"

#include <bit>

#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

void Storage::VerifyBlockAllocSize(const idx_t block_alloc_size) {
  if (!std::has_single_bit(block_alloc_size)) {
    throw InvalidInputException(
      "the block size must be a power of two, got %llu", block_alloc_size);
  }
  if (block_alloc_size < MIN_BLOCK_ALLOC_SIZE) {
    throw InvalidInputException(
      "the block size must be greater or equal than the minimum block size of "
      "%llu, got %llu",
      MIN_BLOCK_ALLOC_SIZE, block_alloc_size);
  }
  if (block_alloc_size > MAX_BLOCK_ALLOC_SIZE) {
    throw InvalidInputException(
      "the block size must be lesser or equal than the maximum block size of "
      "%llu, got %llu",
      MAX_BLOCK_ALLOC_SIZE, block_alloc_size);
  }
}

}  // namespace duckdb
