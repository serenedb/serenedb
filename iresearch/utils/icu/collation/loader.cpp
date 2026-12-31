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

#include <utility>

#include "iresearch/utils/containers/find_or_make.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/icu/collation/data.hpp"

namespace duckdb::collation {

static text::TextUnitReader OpenUnit(uint32_t unit, uint32_t array_count) {
  return {
    text::LoadUnit(collation_units[unit],
                   {collation_dictionary, collation_dictionary_size}),
    array_count,
  };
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

static CollationTailoring ReadTailoring(uint32_t unit) {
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
  return result;
}

const CollationTailoring& GetCollationTailoring(uint32_t unit) {
  static absl::Mutex lock;
  static irs::containers::NodeHashMap<uint32_t, CollationTailoring> tailorings;

  absl::MutexLock guard(lock);
  return irs::containers::FindOrMake(
           tailorings, unit,
           [&] { return std::pair{unit, ReadTailoring(unit)}; })
    ->second;
}

}  // namespace duckdb::collation
