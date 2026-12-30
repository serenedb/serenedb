////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <limits>
#include <span>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

class ParseResult;
class ParseResultAllocator;

struct ParserPackratEntry {
  static constexpr uint32_t NOT_ATTEMPTED = 0;
  static constexpr uint32_t NO_MATCH = std::numeric_limits<uint32_t>::max();

  ParseResult* result = nullptr;
  uint32_t token_index_after = NOT_ATTEMPTED;
  uint32_t annotations = 0;
};

class ParserPackratCache {
 public:
  ParserPackratCache(ParseResultAllocator& allocator_p, idx_t first_token_p,
                     idx_t slot_count_p)
    : allocator(allocator_p),
      first_token(first_token_p),
      slot_count(slot_count_p) {}

  ParserPackratEntry& Entry(idx_t slot, idx_t token_index) {
    const auto offset = token_index - first_token;
    const auto index = offset / BLOCK_TOKENS * slot_count + slot;
    if (index >= blocks.size() || !blocks[index]) {
      AddBlock(index);
    }
    return blocks[index][offset % BLOCK_TOKENS];
  }
  void Clear() { blocks = {}; }

 private:
  static constexpr idx_t BLOCK_TOKENS = 32;

  void AddBlock(idx_t index);

  ParseResultAllocator& allocator;
  std::span<ParserPackratEntry*> blocks;
  idx_t first_token;
  idx_t slot_count;
};

}  // namespace duckdb
