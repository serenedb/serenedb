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

#include "iresearch/io/buffer/block_manager.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

//! InMemoryBlockManager is an implementation for a BlockManager
class InMemoryBlockManager : public BlockManager {
 public:
  using BlockManager::BlockManager;

  // LCOV_EXCL_START
  std::unique_ptr<Block> CreateBlock(block_id_t block_id,
                                     FileBuffer* source_buffer) override {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Cannot perform IO in in-memory database - CreateBlock!"));
  }
  void Read(QueryContext context, Block& block) override {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot perform IO in in-memory database - Read!"));
  }
  void ReadBlocks(QueryContext context, FileBuffer& buffer,
                  block_id_t start_block, idx_t block_count) override {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Cannot perform IO in in-memory database - ReadBlocks!"));
  }
  // LCOV_EXCL_STOP
};

}  // namespace duckdb
