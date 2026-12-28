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

#pragma once

#include "iresearch/utils/constants.hpp"
#include "iresearch/vector/size.hpp"

namespace duckdb {

//! The standard row group size
#define DEFAULT_ROW_GROUP_SIZE 122880ULL
//! The definition of an invalid block
#define INVALID_BLOCK (-1)
//! The maximum block id is 2^62
#define MAXIMUM_BLOCK 4611686018427388000LL

//! The default block allocation size.
#define DEFAULT_BLOCK_ALLOC_SIZE 262144ULL
//! The default block header size.
#define DEFAULT_BLOCK_HEADER_STORAGE_SIZE 8ULL

using block_id_t = int64_t;

struct Storage {
  //! The size of a hard disk sector, only really needed for Direct IO
  constexpr static idx_t SECTOR_SIZE = 4096U;
  //! The minimum block allocation size. This is the minimum size we test in our
  //! nightly tests.
  constexpr static idx_t MIN_BLOCK_ALLOC_SIZE = 16384ULL;
  //! The maximum block allocation size. This is the maximum size currently
  //! supported by duckdb.
  constexpr static idx_t MAX_BLOCK_ALLOC_SIZE = 262144ULL;
  //! The default block header size for blocks written to storage.
  constexpr static idx_t DEFAULT_BLOCK_HEADER_SIZE = sizeof(idx_t);
  //! The default block size.
  constexpr static idx_t DEFAULT_BLOCK_SIZE =
    DEFAULT_BLOCK_ALLOC_SIZE - DEFAULT_BLOCK_HEADER_SIZE;

  //! Ensures that a user-provided block allocation size matches all
  //! requirements.
  static void VerifyBlockAllocSize(const idx_t block_alloc_size);
};

//! Detect mismatching constant values when compiling

#if (DEFAULT_ROW_GROUP_SIZE % STANDARD_VECTOR_SIZE != 0)
#error The row group size must be a multiple of the vector size
#endif
#if (DEFAULT_ROW_GROUP_SIZE < STANDARD_VECTOR_SIZE)
#error Row groups must be able to hold at least one vector
#endif
#if (DEFAULT_BLOCK_ALLOC_SIZE & (DEFAULT_BLOCK_ALLOC_SIZE - 1) != 0)
#error The default block allocation size must be a power of two
#endif

}  // namespace duckdb
