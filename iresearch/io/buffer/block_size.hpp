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

#include <bit>

#include "iresearch/utils/constants.hpp"
#include "iresearch/vector/size.hpp"

namespace duckdb {

//! The standard row group size
inline constexpr uint64_t DEFAULT_ROW_GROUP_SIZE = 122880;
//! The maximum block id is 2^62
inline constexpr int64_t MAXIMUM_BLOCK = 4611686018427388000;

//! The default block allocation size.
inline constexpr uint64_t DEFAULT_BLOCK_ALLOC_SIZE = 262144;
//! The default block header size.
inline constexpr uint64_t DEFAULT_BLOCK_HEADER_STORAGE_SIZE = 8;

using block_id_t = int64_t;

struct Storage {
  //! The size of a hard disk sector, only really needed for Direct IO
  static constexpr idx_t SECTOR_SIZE = 4096U;
  //! The minimum block allocation size. This is the minimum size we test in our
  //! nightly tests.
  static constexpr idx_t MIN_BLOCK_ALLOC_SIZE = 16384ULL;
  //! The maximum block allocation size. This is the maximum size currently
  //! supported by duckdb.
  static constexpr idx_t MAX_BLOCK_ALLOC_SIZE = 262144ULL;
  //! The default block header size for blocks written to storage.
  static constexpr idx_t DEFAULT_BLOCK_HEADER_SIZE = sizeof(idx_t);
  //! The default block size.
  static constexpr idx_t DEFAULT_BLOCK_SIZE =
    DEFAULT_BLOCK_ALLOC_SIZE - DEFAULT_BLOCK_HEADER_SIZE;

  //! Ensures that a user-provided block allocation size matches all
  //! requirements.
  static void VerifyBlockAllocSize(const idx_t block_alloc_size);
};

static_assert(DEFAULT_ROW_GROUP_SIZE % STANDARD_VECTOR_SIZE == 0,
              "a row group is made of whole vectors");
static_assert(std::has_single_bit(DEFAULT_BLOCK_ALLOC_SIZE));

}  // namespace duckdb
