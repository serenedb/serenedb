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

#include <absl/synchronization/mutex.h>

#include <memory>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/icu/collation/data.hpp"

namespace duckdb {
namespace collation {

static text::TextUnitReader OpenUnit(uint32_t unit, uint32_t array_count) {
  return {text::LoadUnit(collation_units[unit],
                         {collation_dictionary, collation_dictionary_size}),
          array_count};
}

static constexpr uint32_t ROOT_ARRAY_COUNT = 13;
static constexpr uint32_t TAILORING_ARRAY_COUNT = 8;

const CollationRoot& GetCollationRoot() {
  // the root collation is read once, the initialization of a local static is
  // thread safe
  static const CollationRoot root = [] {
    auto reader = OpenUnit(COLLATION_ROOT_UNIT, ROOT_ARRAY_COUNT);
    CollationRoot result{};
    result.table.ces = reader.Read<collation_element_t>();
    result.table.trie_stage1 = reader.Read<uint32_t>();
    result.table.trie_stage2 = reader.Read<uint32_t>();
    result.table.expansions = reader.Read<CollationExpansion>();
    result.table.entries = reader.Read<CollationEntry>();
    result.table.contexts = reader.Read<CollationContext>();
    result.table.context_chars = reader.Read<uint32_t>();
    result.han_block_lower = reader.Read<uint32_t>();
    result.han_block_upper = reader.Read<uint32_t>();
    result.han_range_start = reader.Read<uint32_t>();
    result.han_range_index = reader.Read<uint32_t>();
    result.han_range_length = reader.Read<uint16_t>();
    result.compressible_lead_byte = reader.Read<uint8_t>();
    return result;
  }();
  return root;
}

const CollationTailoring& GetCollationTailoring(uint32_t unit) {
  static absl::Mutex lock;
  static irs::containers::FlatHashMap<uint32_t,
                                      std::unique_ptr<CollationTailoring>>
    tailorings;

  absl::MutexLock guard(lock);
  auto& tailoring = tailorings[unit];
  if (!tailoring) {
    auto reader = OpenUnit(unit, TAILORING_ARRAY_COUNT);
    CollationTailoring result{};
    result.table.ces = reader.Read<collation_element_t>();
    result.table.expansions = reader.Read<CollationExpansion>();
    result.table.entries = reader.Read<CollationEntry>();
    result.table.contexts = reader.Read<CollationContext>();
    result.table.context_chars = reader.Read<uint32_t>();
    result.codepoints = reader.Read<uint32_t>(result.count);
    result.values = reader.Read<uint32_t>();
    uint32_t reorder_count;
    const auto reorder = reader.Read<uint8_t>(reorder_count);
    result.reorder_table = reorder_count ? reorder : nullptr;
    tailoring = std::make_unique<CollationTailoring>(result);
  }
  return *tailoring;
}

}  // namespace collation
}  // namespace duckdb
