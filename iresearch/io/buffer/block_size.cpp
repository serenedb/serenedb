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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

void Storage::VerifyBlockAllocSize(const idx_t block_alloc_size) {
  if (!std::has_single_bit(block_alloc_size)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("the block size must be a power of two, got ", block_alloc_size));
  }
  if (block_alloc_size < MIN_BLOCK_ALLOC_SIZE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("the block size must be greater or equal than the "
                            "minimum block size of ",
                            MIN_BLOCK_ALLOC_SIZE, ", got ", block_alloc_size));
  }
  if (block_alloc_size > MAX_BLOCK_ALLOC_SIZE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("the block size must be lesser or equal than the "
                            "maximum block size of ",
                            MAX_BLOCK_ALLOC_SIZE, ", got ", block_alloc_size));
  }
}

}  // namespace duckdb
