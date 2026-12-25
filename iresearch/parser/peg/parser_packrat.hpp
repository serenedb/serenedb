//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parser_packrat.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"

#include <limits>
#include <span>

namespace duckdb {
class ParseResult;
class ParseResultAllocator;

struct ParserPackratEntry {
	static constexpr uint32_t NOT_ATTEMPTED = 0;
	static constexpr uint32_t NO_MATCH = std::numeric_limits<uint32_t>::max();

	ParseResult *result = nullptr;
	uint32_t token_index_after = NOT_ATTEMPTED;
	uint32_t annotations = 0;
};

class ParserPackratCache {
public:
	ParserPackratCache(ParseResultAllocator &allocator, idx_t first_token, idx_t slot_count);

	ParserPackratEntry &Entry(idx_t slot, idx_t token_index) {
		const auto offset = token_index - first_token;
		const auto index = offset / BLOCK_TOKENS * slot_count + slot;
		if (index >= blocks.size() || !blocks[index]) {
			AddBlock(index);
		}
		return blocks[index][offset % BLOCK_TOKENS];
	}
	void Clear() {
		blocks = {};
	}

private:
	static constexpr idx_t BLOCK_TOKENS = 32;

	void AddBlock(idx_t index);

	ParseResultAllocator &allocator;
	std::span<ParserPackratEntry *> blocks;
	idx_t first_token;
	idx_t slot_count;
};

} // namespace duckdb
