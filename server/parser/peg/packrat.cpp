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

#include "server/parser/peg/packrat.hpp"

#include "server/parser/peg/matcher/matcher.hpp"

namespace duckdb {

ParserPackratCache::ParserPackratCache(ParseResultAllocator& allocator_p,
                                       idx_t first_token_p, idx_t slot_count_p)
  : allocator(allocator_p),
    first_token(first_token_p),
    slot_count(slot_count_p) {}

void ParserPackratCache::AddBlock(idx_t index) {
  if (index >= blocks.size()) {
    const auto count =
      std::max<idx_t>((index / slot_count + 1) * slot_count, 2 * blocks.size());
    auto grown = reinterpret_cast<ParserPackratEntry**>(
      allocator.Allocate(count * sizeof(ParserPackratEntry*)));
    std::fill(std::uninitialized_copy(blocks.begin(), blocks.end(), grown),
              grown + count, nullptr);
    blocks = {grown, count};
  }
  blocks[index] = reinterpret_cast<ParserPackratEntry*>(
    allocator.Allocate(BLOCK_TOKENS * sizeof(ParserPackratEntry)));
  std::uninitialized_value_construct_n(blocks[index], BLOCK_TOKENS);
}

}  // namespace duckdb
