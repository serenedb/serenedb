//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/in_memory_block_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/exception.hpp"
#include "iresearch/storage/block_manager.hpp"

namespace duckdb {

//! InMemoryBlockManager is an implementation for a BlockManager
class InMemoryBlockManager : public BlockManager {
public:
	using BlockManager::BlockManager;

	// LCOV_EXCL_START
	std::unique_ptr<Block> CreateBlock(block_id_t block_id, FileBuffer *source_buffer) override {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Cannot perform IO in in-memory database - CreateBlock!"));
	}
	void Read(QueryContext context, Block &block) override {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Cannot perform IO in in-memory database - Read!"));
	}
	void ReadBlocks(QueryContext context, FileBuffer &buffer, block_id_t start_block, idx_t block_count) override {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Cannot perform IO in in-memory database - ReadBlocks!"));
	}
	// LCOV_EXCL_STOP
};
} // namespace duckdb
