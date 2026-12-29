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

#include "iresearch/utils/icu/collation/collator.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <memory>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/icu/collation/data.hpp"
#include "iresearch/utils/icu/normalizer.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {
namespace collation {

//===--------------------------------------------------------------------===//
// Weight constants
//===--------------------------------------------------------------------===//
// A collation element holds a 32-bit primary weight and 16-bit secondary and
// tertiary weights, every weight is a left-aligned sequence of bytes.

static constexpr uint8_t LEVEL_SEPARATOR_BYTE = 0x01;
static constexpr uint8_t MERGE_SEPARATOR_BYTE = 0x02;
static constexpr uint32_t MERGE_SEPARATOR_PRIMARY = 0x02000000;
static constexpr uint8_t PRIMARY_COMPRESSION_LOW_BYTE = 0x03;
static constexpr uint8_t PRIMARY_COMPRESSION_HIGH_BYTE = 0xFF;
static constexpr uint32_t COMPRESSIBLE_LEAD_BYTE = 0x100;

static constexpr uint32_t COMMON_WEIGHT = 0x0500;
static constexpr uint32_t STARTS_CONTRACTION = 1;

static constexpr uint32_t CASE_MASK = 0xC000;
static constexpr uint32_t ONLY_TERTIARY_MASK = 0x3F3F;
static constexpr uint32_t CASE_AND_TERTIARY_MASK =
  CASE_MASK | ONLY_TERTIARY_MASK;

// runs of common weights are compressed into a single byte per level
struct CommonWeights {
  uint32_t low;
  uint32_t middle;
  uint32_t high;
  uint32_t max_count;
  uint32_t step = 1;
};

static constexpr CommonWeights SEC_COMMON{0x05, 0x25, 0x45, 0x21};
static constexpr CommonWeights CASE_LOWER_FIRST_COMMON{0x10, 0x70, 0xD0, 7,
                                                       0x10};
static constexpr CommonWeights CASE_UPPER_FIRST_COMMON{0x30, 0x30, 0xF0, 13,
                                                       0x10};
static constexpr CommonWeights TER_ONLY_COMMON{0x05, 0x65, 0xC5, 0x61};
static constexpr CommonWeights TER_LOWER_FIRST_COMMON{0x05, 0x25, 0x45, 0x21};
static constexpr CommonWeights TER_UPPER_FIRST_COMMON{0x85, 0xA5, 0xC5, 0x21};
static constexpr CommonWeights QUAT_COMMON{0x1C, 0x8C, 0xFC, 0x71};
static constexpr uint32_t MIN_COMMON_MAX_COUNT = 7;
template<CaseFirst CASE_FIRST>
static constexpr CommonWeights TERTIARY_COMMON =
  CASE_FIRST == CaseFirst::DEFAULT       ? TER_ONLY_COMMON
  : CASE_FIRST == CaseFirst::LOWER_FIRST ? TER_LOWER_FIRST_COMMON
                                         : TER_UPPER_FIRST_COMMON;
static constexpr uint32_t QUAT_SHIFTED_LIMIT_BYTE = QUAT_COMMON.low - 1;

//! Han characters are ordered by radical/stroke, their primary weights are
//! assigned sequentially from the Han primary range
static constexpr uint32_t HAN_FIRST_LEAD_BYTE = 0xFA;
static constexpr uint32_t HAN_THIRD_BYTE_COUNT = 127;
static constexpr uint32_t HAN_PER_LEAD_BYTE = HAN_THIRD_BYTE_COUNT * 254;
//! Code points without a mapping get a primary weight computed from the code
//! point
static constexpr uint32_t UNASSIGNED_IMPLICIT_LEAD_BYTE = 0xFE;

//===--------------------------------------------------------------------===//
// Collation element lookup
//===--------------------------------------------------------------------===//

static collation_element_t MakeElement(uint32_t primary, uint32_t secondary,
                                       uint32_t tertiary) {
  return (static_cast<collation_element_t>(primary) << 32) |
         (static_cast<collation_element_t>(secondary) << 16) | tertiary;
}

//! Returns the position of a Han character in radical/stroke order, or false if
//! it is not a Han character
static bool GetHanIndex(const CollationRoot& root, uint32_t codepoint,
                        uint32_t& result) {
  // only the ranges of the block the code point is in have to be searched
  uint32_t lower = root.han_block_lower[codepoint >> HAN_BLOCK_SHIFT];
  uint32_t upper = root.han_block_upper[codepoint >> HAN_BLOCK_SHIFT];
  while (lower < upper) {
    auto middle = (lower + upper) / 2;
    auto start = root.han_range_start[middle];
    if (codepoint < start) {
      upper = middle;
    } else if (codepoint >= start + root.han_range_length[middle]) {
      lower = middle + 1;
    } else {
      result = root.han_range_index[middle] + (codepoint - start);
      return true;
    }
  }
  return false;
}

static bool StartsContraction(uint64_t expansion) {
  return static_cast<uint32_t>(expansion) == STARTS_CONTRACTION;
}

static uint64_t ContractionByte(uint8_t byte) {
  return 1ULL << (32 + byte % 32);
}

//! The collation element of a code point that has no mapping in the table
static collation_element_t ImplicitElement(const CollationRoot& root,
                                           uint32_t codepoint) {
  uint32_t index;
  uint32_t primary;
  if (GetHanIndex(root, codepoint, index)) {
    auto lead = HAN_FIRST_LEAD_BYTE + index / HAN_PER_LEAD_BYTE;
    auto rest = index % HAN_PER_LEAD_BYTE;
    primary = (lead << 24) | ((0x02 + rest / HAN_THIRD_BYTE_COUNT) << 16) |
              ((0x02 + 2 * (rest % HAN_THIRD_BYTE_COUNT)) << 8);
  } else {
    auto value = codepoint + 1;
    primary = 2 + (value % 18) * 14;
    value /= 18;
    primary |= (2 + (value % 254)) << 8;
    value /= 254;
    primary |= (4 + (value % 251)) << 16;
    primary |= UNASSIGNED_IMPLICIT_LEAD_BYTE << 24;
  }
  return MakeElement(primary, COMMON_WEIGHT, COMMON_WEIGHT);
}

//===--------------------------------------------------------------------===//
// Collation element generation
//===--------------------------------------------------------------------===//

void TailoredBlocks::Build(const uint32_t* codepoints, uint32_t count) {
  bounds.resize(BOUND_COUNT + 1);
  uint32_t position = 0;
  for (uint32_t block = 0; block <= BOUND_COUNT; block++) {
    while (position < count && codepoints[position] < (block << BOUND_SHIFT)) {
      position++;
    }
    bounds[block] = position;
  }
  for (uint32_t i = 0; i < count; i++) {
    auto block = codepoints[i] >> BITMAP_SHIFT;
    bitmap[block / 64] |= 1ULL << (block % 64);
  }
}

static uint32_t FindTailored(const uint32_t* codepoints, uint32_t lower,
                             uint32_t upper, uint32_t codepoint) {
  if (lower == upper || codepoint < codepoints[lower] ||
      codepoint > codepoints[upper - 1]) {
    return upper;
  }
  const auto last = upper - 1;
  const auto after = std::min(codepoints[last] - codepoint, last - lower);
  const auto before = std::min(codepoint - codepoints[lower], last - lower);
  const auto found = std::lower_bound(codepoints + last - after,
                                      codepoints + lower + before, codepoint);
  return *found == codepoint ? static_cast<uint32_t>(found - codepoints)
                             : upper;
}

IRS_FORCE_INLINE uint32_t
Collator::LookupValue(const CollationRoot& root, uint32_t codepoint,
                      const CollationTable*& table) const {
  if (tailored.Contains(codepoint)) {
    uint32_t lower;
    uint32_t upper;
    tailored.GetRange(codepoint, lower, upper);
    const auto position =
      FindTailored(tailoring->codepoints, lower, upper, codepoint);
    if (position != upper) {
      table = &tailoring->table;
      return tailoring->values[position];
    }
  }
  table = &root.table;
  const auto block = table->trie_stage1[codepoint >> COLLATION_TRIE_SHIFT];
  return table->trie_stage2[block + (codepoint & COLLATION_TRIE_MASK)];
}

class ElementGenerator {
 public:
  ElementGenerator(const Collator& collator_p, CollationBuffer& buffer)
    : collator(collator_p),
      root(GetCollationRoot()),
      table(&root.table),
      text(buffer.text),
      skipped(buffer.skipped) {}

  void Generate(std::vector<collation_element_t>& result);

 private:
  //! Appends the elements at [offset, offset + count) of the table
  void AppendElements(uint32_t offset, uint32_t count,
                      std::vector<collation_element_t>& result);
  //! Matches the contexts of an entry at the current position, returns true if
  //! one matched
  bool MatchContext(const CollationEntry& entry, idx_t position,
                    uint32_t& ce_offset, uint32_t& ce_count, idx_t& consumed);
  bool MatchContraction(const CollationContext& context, idx_t position,
                        idx_t& consumed);
  bool MatchPrefix(const CollationContext& context, idx_t position);

 private:
  const Collator& collator;
  const CollationRoot& root;
  //! the table the code point that is being processed comes from
  const CollationTable* table;
  std::vector<uint32_t>& text;
  //! the positions a discontiguous contraction matched, reused across the
  //! characters
  std::vector<idx_t>& skipped;
};

void ElementGenerator::AppendElements(
  uint32_t offset, uint32_t count, std::vector<collation_element_t>& result) {
  for (uint32_t i = 0; i < count; i++) {
    auto element = table->ces[offset + i];
    if (element != 0) {
      // completely ignorable elements are not emitted
      result.push_back(element);
    }
  }
}

bool ElementGenerator::MatchPrefix(const CollationContext& context,
                                   idx_t position) {
  if (position < context.chars_length) {
    return false;
  }
  // the context is stored in reverse order, closest character first
  for (uint32_t i = 0; i < context.chars_length; i++) {
    if (text[position - 1 - i] !=
        table->context_chars[context.chars_offset + i]) {
      return false;
    }
  }
  return true;
}

bool ElementGenerator::MatchContraction(const CollationContext& context,
                                        idx_t position, idx_t& consumed) {
  auto chars = table->context_chars + context.chars_offset;
  if (position + 1 >= text.size()) {
    return false;
  }
  // the contraction only matches when the next character continues it, or is a
  // mark that the contraction can reach across
  auto next = text[position + 1];
  if (next != chars[0] && text::Normalizer::CombiningClass(next) == 0) {
    return false;
  }
  // a contraction can skip over combining marks that do not block the character
  // it continues with, which is the case when their combining class is lower
  idx_t pos = position + 1;
  uint32_t matched = 0;
  bool discontiguous = false;
  skipped.clear();
  while (matched < context.chars_length && pos < text.size()) {
    auto combining_class = text::Normalizer::CombiningClass(text[pos]);
    if (text[pos] == chars[matched]) {
      if (discontiguous && combining_class == 0) {
        // only combining marks can be moved out of order
        return false;
      }
      if (discontiguous) {
        skipped.push_back(pos);
      }
      matched++;
      pos++;
      continue;
    }
    if (combining_class == 0 ||
        combining_class >= text::Normalizer::CombiningClass(chars[matched])) {
      // the character blocks the rest of the contraction
      return false;
    }
    discontiguous = true;
    pos++;
  }
  if (matched < context.chars_length) {
    return false;
  }
  // everything up to the first skipped character is consumed directly
  consumed = skipped.empty() ? context.chars_length + 1 : 1;
  return true;
}

bool ElementGenerator::MatchContext(const CollationEntry& entry, idx_t position,
                                    uint32_t& ce_offset, uint32_t& ce_count,
                                    idx_t& consumed) {
  for (uint32_t i = 0; i < entry.context_count; i++) {
    auto& context = table->contexts[entry.context_offset + i];
    if (context.type == COLLATION_CONTEXT_PREFIX) {
      if (!MatchPrefix(context, position)) {
        continue;
      }
      consumed = 1;
      skipped.clear();
    } else if (!MatchContraction(context, position, consumed)) {
      continue;
    }
    ce_offset = context.ce_offset;
    ce_count = context.ce_count;
    return true;
  }
  return false;
}

void ElementGenerator::Generate(std::vector<collation_element_t>& result) {
  idx_t position = 0;
  while (position < text.size()) {
    auto codepoint = text[position];
    if (codepoint < Collator::FAST_LIMIT) {
      const auto element = collator.fast_elements[codepoint];
      const auto expansion = collator.fast_expansions[codepoint];
      if (element != 0 && !StartsContraction(expansion)) {
        // the character maps to its elements no matter what surrounds it
        result.push_back(element);
        if (expansion != 0) {
          result.push_back(expansion);
        }
        position++;
        continue;
      }
    }
    const auto value = collator.LookupValue(root, codepoint, table);
    auto tag = value >> COLLATION_TAG_SHIFT;
    auto index = value & COLLATION_INDEX_MASK;
    idx_t consumed = 1;
    if (tag == COLLATION_TAG_CONTEXTS) {
      auto& entry = table->entries[index];
      uint32_t ce_offset;
      uint32_t ce_count;
      if (MatchContext(entry, position, ce_offset, ce_count, consumed)) {
        AppendElements(ce_offset, ce_count, result);
        // characters that were skipped by a discontiguous contraction are
        // removed from the text, the remaining characters keep their relative
        // order
        for (idx_t i = skipped.size(); i > 0; i--) {
          text.erase(text.begin() + static_cast<int64_t>(skipped[i - 1]));
        }
      } else if (entry.ce_count > 0) {
        AppendElements(entry.ce_offset, entry.ce_count, result);
      } else {
        result.push_back(ImplicitElement(root, codepoint));
      }
    } else if (tag == COLLATION_TAG_SINGLE) {
      auto element = table->ces[index];
      if (element != 0) {
        result.push_back(element);
      }
    } else if (tag == COLLATION_TAG_EXPANSION) {
      auto& expansion = table->expansions[index];
      AppendElements(expansion.ce_offset, expansion.ce_count, result);
    } else {
      result.push_back(ImplicitElement(root, codepoint));
    }
    position += consumed;
  }
}

//===--------------------------------------------------------------------===//
// Sort key generation
//===--------------------------------------------------------------------===//

static constexpr uint32_t SECONDARY_LEVEL_FLAG = 0x04;
static constexpr uint32_t CASE_LEVEL_FLAG = 0x08;
static constexpr uint32_t TERTIARY_LEVEL_FLAG = 0x10;
static constexpr uint32_t QUATERNARY_LEVEL_FLAG = 0x20;

//! The levels that are written for a given strength
static uint32_t GetLevelMask(const CollationSettings& settings) {
  uint32_t levels = settings.case_level ? CASE_LEVEL_FLAG : 0;
  if (settings.strength >= CollationStrength::SECONDARY) {
    levels |= SECONDARY_LEVEL_FLAG;
  }
  if (settings.strength >= CollationStrength::TERTIARY) {
    levels |= TERTIARY_LEVEL_FLAG;
  }
  if (settings.strength >= CollationStrength::QUATERNARY) {
    levels |= QUATERNARY_LEVEL_FLAG;
  }
  return levels;
}

struct LevelSettings {
  explicit LevelSettings(const CollationSettings& settings)
    : levels(GetLevelMask(settings)),
      tertiary_case(settings.case_level ? CaseFirst::DEFAULT
                                        : settings.case_first),
      upper_first(settings.case_first == CaseFirst::UPPER_FIRST),
      primary_strength(settings.strength == CollationStrength::PRIMARY),
      alternate_shifted(settings.alternate_shifted),
      backward_secondary(settings.backward_secondary),
      weight_mask(~0U) {}

  uint32_t levels;
  //! the case bits are only kept in the tertiary weight when caseFirst is set
  //! without a case level
  CaseFirst tertiary_case;
  bool upper_first;
  bool primary_strength;
  bool alternate_shifted;
  bool backward_secondary;
  uint32_t weight_mask;
};

//! The settings almost every collation uses: tertiary strength, no case level
//! and no shifting
template<CaseFirst CASE_FIRST>
struct SimpleLevelSettings {
  static constexpr uint32_t levels = SECONDARY_LEVEL_FLAG | TERTIARY_LEVEL_FLAG;
  static constexpr CaseFirst tertiary_case = CASE_FIRST;
  static constexpr bool upper_first = false;
  static constexpr bool primary_strength = false;
  static constexpr bool alternate_shifted = false;
  static constexpr bool backward_secondary = false;
  static constexpr uint32_t weight_mask =
    0xFFFF0000 | (CASE_FIRST == CaseFirst::DEFAULT ? ONLY_TERTIARY_MASK
                                                   : CASE_AND_TERTIARY_MASK);
};

//! A single level of the sort key, the levels are concatenated once all
//! elements are processed
struct SortKeyLevel {
  explicit SortKeyLevel(std::span<uint8_t> bytes) : end(bytes.data()) {}

  IRS_FORCE_INLINE void AppendByte(uint32_t byte) {
    *end++ = static_cast<uint8_t>(byte);
  }
  //! Appends a 16-bit weight, dropping the trailing zero byte
  IRS_FORCE_INLINE void AppendWeight16(uint32_t weight) {
    absl::big_endian::Store16(end, static_cast<uint16_t>(weight));
    end += (weight & 0xFF) != 0 ? 2 : 1;
  }
  //! Appends a 16-bit weight in reverse byte order, used by the backwards
  //! secondary level
  void AppendReverseWeight16(uint32_t weight) {
    if ((weight & 0xFF) != 0) {
      AppendByte(weight);
    }
    AppendByte(weight >> 8);
  }
  //! Appends a 32-bit weight, dropping the trailing zero bytes
  IRS_FORCE_INLINE void AppendWeight32(uint32_t weight) {
    absl::big_endian::Store32(end, weight);
    end += 4 - static_cast<size_t>(std::countr_zero(weight)) / 8;
  }
  template<CommonWeights COMMON>
  IRS_FORCE_INLINE void FlushCommon(bool next_is_lower) {
    if (common == 0) {
      return;
    }
    common--;
    while (common >= COMMON.max_count) {
      AppendByte(COMMON.middle);
      common -= COMMON.max_count;
    }
    AppendByte(next_is_lower ? COMMON.low + common * COMMON.step
                             : COMMON.high - common * COMMON.step);
    common = 0;
  }

  uint8_t* end;
  uint32_t common = 0;
};

template<typename SETTINGS>
class SortKeyWriter {
 public:
  static constexpr idx_t BATCH_SIZE = 64;

  SortKeyWriter(const SETTINGS& settings_p, const uint16_t* lead_bytes_p,
                CollationBuffer& buffer_p)
    : settings(settings_p),
      lead_bytes(lead_bytes_p),
      buffer(buffer_p),
      primaries(buffer.key),
      secondaries(buffer.levels[0]),
      cases(buffer.levels[1]),
      tertiaries(buffer.levels[2]),
      quaternaries(buffer.levels[3]) {}

  IRS_FORCE_INLINE void ReserveBatch() {
    const auto reserve = [](auto& bytes, auto& level) IRS_FORCE_INLINE {
      Reserve(bytes, level,
              BATCH_SIZE * MAX_ELEMENT_SIZE + MaxCommonSize(level));
    };
    reserve(buffer.key, primaries);
    ForEachLowerLevel(reserve);
  }

  IRS_FORCE_INLINE void Append(collation_element_t element) {
    const auto primary = static_cast<uint32_t>(element >> 32);
    if (settings.alternate_shifted) {
      if (primary > MERGE_SEPARATOR_PRIMARY &&
          primary <= variable_top_primary) {
        // a variable element, shift it to the quaternary level and ignore
        // the primary ignorables that follow it
        if (Writes(QUATERNARY_LEVEL_FLAG)) {
          AppendVariable(Reorder(primary, lead_bytes[primary >> 24]));
        }
        after_variable = true;
        return;
      }
      if (after_variable && primary == 0) {
        return;
      }
      after_variable = false;
    }
    const auto lower = static_cast<uint32_t>(element);
    if (primary != 0) {
      AppendPrimary(primary);
      if ((lower & settings.weight_mask) ==
            (COMMON_WEIGHT << 16 | COMMON_WEIGHT) &&
          !(settings.backward_secondary &&
            primary == MERGE_SEPARATOR_PRIMARY)) {
        secondaries.common++;
        cases.common++;
        tertiaries.common++;
        quaternaries.common++;
        return;
      }
    }
    if (lower == 0) {
      // completely ignorable
      return;
    }
    if (Writes(SECONDARY_LEVEL_FLAG)) {
      AppendSecondary(primary, lower >> 16);
    }
    if (Writes(CASE_LEVEL_FLAG)) {
      AppendCase(primary, lower);
    }
    if (Writes(TERTIARY_LEVEL_FLAG)) {
      ResolveTertiaryCase([&]<CaseFirst CASE_FIRST>() IRS_FORCE_INLINE {
        AppendTertiary<CASE_FIRST>(lower);
      });
    }
    if (Writes(QUATERNARY_LEVEL_FLAG)) {
      AppendQuaternary(lower);
    }
  }

  IRS_FORCE_INLINE std::span<const uint8_t> Finish() {
    if (settings.backward_secondary) {
      ReverseSecondaries();
    }
    idx_t size = 0;
    ForEachLowerLevel([&](auto& bytes, auto& level) IRS_FORCE_INLINE {
      size += Size(bytes, level) + MaxCommonSize(level) + 1;
    });
    Reserve(buffer.key, primaries, size);
    if (Writes(SECONDARY_LEVEL_FLAG)) {
      AppendLevel<SEC_COMMON>(buffer.levels[0], secondaries);
    }
    if (Writes(CASE_LEVEL_FLAG)) {
      AppendCaseLevel();
    }
    if (Writes(TERTIARY_LEVEL_FLAG)) {
      ResolveTertiaryCase([&]<CaseFirst CASE_FIRST>() IRS_FORCE_INLINE {
        AppendLevel<TERTIARY_COMMON<CASE_FIRST>>(buffer.levels[2], tertiaries);
      });
    }
    if (Writes(QUATERNARY_LEVEL_FLAG)) {
      if (!settings.alternate_shifted &&
          Size(buffer.levels[3], quaternaries) == 0) {
        // with alternate=non-ignorable and only common weights nothing needs to
        // be written
        quaternaries.common = 0;
      }
      AppendLevel<QUAT_COMMON>(buffer.levels[3], quaternaries);
    }
    return {buffer.key.data(), primaries.end};
  }

 private:
  static constexpr idx_t MAX_ELEMENT_SIZE = 5;

  bool Writes(uint32_t level) const { return (settings.levels & level) != 0; }

  template<typename F>
  IRS_FORCE_INLINE void ForEachLowerLevel(F&& f) {
    if (Writes(SECONDARY_LEVEL_FLAG)) {
      f(buffer.levels[0], secondaries);
    }
    if (Writes(CASE_LEVEL_FLAG)) {
      f(buffer.levels[1], cases);
    }
    if (Writes(TERTIARY_LEVEL_FLAG)) {
      f(buffer.levels[2], tertiaries);
    }
    if (Writes(QUATERNARY_LEVEL_FLAG)) {
      f(buffer.levels[3], quaternaries);
    }
  }

  template<typename F>
  IRS_FORCE_INLINE void ResolveTertiaryCase(F&& f) {
    switch (settings.tertiary_case) {
      case CaseFirst::DEFAULT:
        return f.template operator()<CaseFirst::DEFAULT>();
      case CaseFirst::LOWER_FIRST:
        return f.template operator()<CaseFirst::LOWER_FIRST>();
      case CaseFirst::UPPER_FIRST:
        return f.template operator()<CaseFirst::UPPER_FIRST>();
    }
  }

  static idx_t Size(const irs::ScratchVector<uint8_t>& bytes,
                    const SortKeyLevel& level) {
    return static_cast<idx_t>(level.end - bytes.data());
  }

  static idx_t MaxCommonSize(const SortKeyLevel& level) {
    return level.common / MIN_COMMON_MAX_COUNT + 1;
  }

  IRS_FORCE_INLINE static void Reserve(irs::ScratchVector<uint8_t>& bytes,
                                       SortKeyLevel& level, idx_t count) {
    if (static_cast<idx_t>(bytes.data() + bytes.size() - level.end) < count)
      [[unlikely]] {
      level.end = Grow(bytes, level.end, count);
    }
  }

  IRS_NO_INLINE static uint8_t* Grow(irs::ScratchVector<uint8_t>& bytes,
                                     const uint8_t* end, idx_t count) {
    const auto used = static_cast<idx_t>(end - bytes.data());
    bytes.resize(std::max(bytes.size() * 2, used + count));
    return bytes.data() + used;
  }

  IRS_FORCE_INLINE static uint32_t Reorder(uint32_t primary,
                                           uint32_t lead_byte) {
    return (primary & 0x00FFFFFF) | (lead_byte << 24);
  }

  IRS_FORCE_INLINE void AppendPrimary(uint32_t primary) {
    const uint32_t lead_byte = lead_bytes[primary >> 24];
    const bool compressible = lead_byte >= COMPRESSIBLE_LEAD_BYTE;
    primary = Reorder(primary, lead_byte);
    const auto lead = primary >> 24;
    if (compressible && lead == previous_primary >> 24) {
      primaries.AppendWeight32(primary << 8);
      return;
    }
    if (previous_primary != 0) {
      if (primary >= previous_primary) {
        primaries.AppendByte(PRIMARY_COMPRESSION_HIGH_BYTE);
      } else if (lead > MERGE_SEPARATOR_BYTE) {
        // no compression terminator at the end of a merged segment
        primaries.AppendByte(PRIMARY_COMPRESSION_LOW_BYTE);
      }
    }
    primaries.AppendWeight32(primary);
    previous_primary = compressible ? primary : 0;
  }

  void AppendVariable(uint32_t primary) {
    quaternaries.template FlushCommon<QUAT_COMMON>(true);
    if ((primary >> 24) >= QUAT_SHIFTED_LIMIT_BYTE) {
      // keep shifted primaries out of the common compression range
      quaternaries.AppendByte(QUAT_SHIFTED_LIMIT_BYTE);
    }
    quaternaries.AppendWeight32(primary);
  }

  IRS_FORCE_INLINE void AppendSecondary(uint32_t primary, uint32_t secondary) {
    if (settings.backward_secondary && primary == MERGE_SEPARATOR_PRIMARY) {
      // backwards secondary weights are compared within segments
      // that are separated by the merge separator
      ReverseSecondaries();
      secondaries.AppendByte(MERGE_SEPARATOR_BYTE);
      previous_secondary = 0;
      secondary_segment_start = Size(buffer.levels[0], secondaries);
    } else if (secondary == COMMON_WEIGHT) {
      secondaries.common++;
    } else if (secondary == 0) {
      // secondary ignorable
    } else if (settings.backward_secondary) {
      FlushReversedSecondaries();
      secondaries.AppendReverseWeight16(secondary);
      previous_secondary = secondary;
    } else {
      secondaries.template FlushCommon<SEC_COMMON>(secondary < COMMON_WEIGHT);
      secondaries.AppendWeight16(secondary);
    }
  }

  void FlushReversedSecondaries() {
    if (secondaries.common == 0) {
      return;
    }
    const auto middles = (secondaries.common - 1) / SEC_COMMON.max_count;
    const auto rest = (secondaries.common - 1) % SEC_COMMON.max_count;
    secondaries.AppendByte(previous_secondary < COMMON_WEIGHT
                             ? SEC_COMMON.low + rest
                             : SEC_COMMON.high - rest);
    for (uint32_t i = 0; i < middles; i++) {
      secondaries.AppendByte(SEC_COMMON.middle);
    }
    secondaries.common = 0;
  }

  void ReverseSecondaries() {
    FlushReversedSecondaries();
    std::reverse(buffer.levels[0].data() + secondary_segment_start,
                 secondaries.end);
  }

  void AppendCase(uint32_t primary, uint32_t lower) {
    if (settings.primary_strength ? primary == 0 : lower <= 0xFFFF) {
      return;
    }
    const auto case_bits = (lower & CASE_MASK) >> 14;
    if (case_bits == 0) {
      cases.common++;
    } else if (settings.upper_first) {
      // upperFirst: common weights compress to nibbles 3..15, mixed is 2,
      // upper is 1
      cases.template FlushCommon<CASE_UPPER_FIRST_COMMON>(true);
      cases.AppendByte(CASE_UPPER_FIRST_COMMON.low - (case_bits << 4));
    } else {
      // lowerFirst: common weights compress to nibbles 1..7..13, mixed is
      // 14, upper is 15
      cases.template FlushCommon<CASE_LOWER_FIRST_COMMON>(false);
      cases.AppendByte(CASE_LOWER_FIRST_COMMON.high + (case_bits << 4));
    }
  }

  template<CaseFirst CASE_FIRST>
  IRS_FORCE_INLINE void AppendTertiary(uint32_t lower) {
    auto tertiary =
      lower & (CASE_FIRST == CaseFirst::DEFAULT ? ONLY_TERTIARY_MASK
                                                : CASE_AND_TERTIARY_MASK);
    if (tertiary == COMMON_WEIGHT) {
      tertiaries.common++;
      return;
    }
    if constexpr (CASE_FIRST == CaseFirst::UPPER_FIRST) {
      if (lower > 0xFFFF) {
        // invert the case bits of primary and secondary elements
        tertiary ^= CASE_MASK;
        if (tertiary < (TER_UPPER_FIRST_COMMON.high << 8)) {
          tertiary -= 0x4000;
        }
      } else {
        // keep the uppercase bits of tertiary elements
        tertiary += 0x4000;
      }
      tertiaries.template FlushCommon<TERTIARY_COMMON<CASE_FIRST>>(
        tertiary < (TER_UPPER_FIRST_COMMON.low << 8));
    } else {
      tertiaries.template FlushCommon<TERTIARY_COMMON<CASE_FIRST>>(
        tertiary < COMMON_WEIGHT);
      if (tertiary > COMMON_WEIGHT) {
        // lead bytes 06..BF move to 46..FF, and without case bits 06..3F move
        // to C6..FF
        tertiary += CASE_FIRST == CaseFirst::LOWER_FIRST ? 0x4000 : 0xC000;
      }
    }
    tertiaries.AppendWeight16(tertiary);
  }

  void AppendQuaternary(uint32_t lower) {
    const auto quaternary = (lower >> 6) & 3;
    if (quaternary == 0) {
      quaternaries.common++;
      return;
    }
    quaternaries.template FlushCommon<QUAT_COMMON>(false);
    quaternaries.AppendByte(QUAT_COMMON.high + quaternary);
  }

  template<CommonWeights COMMON>
  IRS_FORCE_INLINE void AppendLevel(const irs::ScratchVector<uint8_t>& bytes,
                                    const SortKeyLevel& level) {
    primaries.AppendByte(LEVEL_SEPARATOR_BYTE);
    if (const auto size = Size(bytes, level); size != 0) {
      memcpy(primaries.end, bytes.data(), size);
      primaries.end += size;
    }
    primaries.common = level.common;
    primaries.template FlushCommon<COMMON>(true);
  }

  void AppendCaseLevel() {
    if (settings.upper_first) {
      cases.template FlushCommon<CASE_UPPER_FIRST_COMMON>(true);
    } else if (Size(buffer.levels[1], cases) != 0) {
      cases.template FlushCommon<CASE_LOWER_FIRST_COMMON>(true);
    }
    primaries.AppendByte(LEVEL_SEPARATOR_BYTE);
    // the nibbles are written as pairs
    const uint8_t* value = buffer.levels[1].data();
    for (; cases.end - value > 1; value += 2) {
      primaries.AppendByte(value[0] | (value[1] >> 4));
    }
    if (value != cases.end) {
      primaries.AppendByte(*value);
    }
  }

  const SETTINGS settings;
  const uint16_t* const lead_bytes;
  CollationBuffer& buffer;

  SortKeyLevel primaries;
  SortKeyLevel secondaries;
  SortKeyLevel cases;
  SortKeyLevel tertiaries;
  SortKeyLevel quaternaries;
  uint32_t previous_primary =
    0;  // 0 means no primary compression is in progress
  uint32_t previous_secondary = 0;
  idx_t secondary_segment_start = 0;
  bool after_variable = false;
};

//===--------------------------------------------------------------------===//
// Collator
//===--------------------------------------------------------------------===//

//! Looks up a collation by name, the names are sorted so that the lookup is a
//! search
static const CollationInfo* FindCollation(std::string_view collation) {
  const auto end = collation_infos + collation_count;
  const auto found =
    std::lower_bound(collation_infos, end, collation,
                     [](const CollationInfo& info, std::string_view name) {
                       return info.name < name;
                     });
  return found != end && found->name == collation ? found : nullptr;
}

Collator::Collator(const CollationInfo& info)
  : settings{
      .strength = static_cast<CollationStrength>(info.strength),
      .case_level = info.case_level,
      .case_first = static_cast<CaseFirst>(info.case_first),
      .alternate_shifted = info.alternate_shifted,
      .backward_secondary = info.backward_secondary,
      .normalization = info.normalization,
    },
    tailoring(&GetCollationTailoring(info.unit)) {
  BuildFastPath();
}

const Collator& Collator::Get(std::string_view collation) {
  static absl::Mutex lock;
  static irs::containers::FlatHashMap<const CollationInfo*,
                                      std::unique_ptr<const Collator>>
    collators;

  const auto info = FindCollation(absl::AsciiStrToLower(collation));
  absl::MutexLock guard(lock);
  auto& collator = collators[info];
  if (!collator) {
    collator = info ? std::make_unique<const Collator>(*info)
                    : std::make_unique<const Collator>(CollationSettings{});
  }
  return *collator;
}

void Collator::BuildFastPath() {
  auto& root = GetCollationRoot();
  if (tailoring) {
    tailored.Build(tailoring->codepoints, tailoring->count);
  }
  // characters that map to one or two elements without depending on their
  // neighbours are collated without decomposing the string or searching the
  // tables
  for (uint32_t codepoint = 0; codepoint < FAST_LIMIT; codepoint++) {
    if (text::Normalizer::CombiningClass(codepoint) != 0) {
      continue;
    }
    const CollationTable* table;
    auto value = LookupValue(root, codepoint, table);
    auto tag = value >> COLLATION_TAG_SHIFT;
    auto index = value & COLLATION_INDEX_MASK;
    if (tag == COLLATION_TAG_SINGLE) {
      fast_elements[codepoint] = table->ces[index];
    } else if (tag == COLLATION_TAG_EXPANSION &&
               table->expansions[index].ce_count == 2) {
      auto offset = table->expansions[index].ce_offset;
      fast_elements[codepoint] = table->ces[offset];
      fast_expansions[codepoint] = table->ces[offset + 1];
    } else if (tag == COLLATION_TAG_CONTEXTS) {
      auto& entry = table->entries[index];
      const std::span contexts(table->contexts + entry.context_offset,
                               entry.context_count);
      if (entry.ce_count != 1 ||
          absl::c_any_of(contexts, [](const CollationContext& context) {
            return context.type != COLLATION_CONTEXT_CONTRACTION;
          })) {
        continue;
      }
      fast_elements[codepoint] = table->ces[entry.ce_offset];
      fast_expansions[codepoint] = STARTS_CONTRACTION;
      for (auto& context : contexts) {
        auto next = table->context_chars[context.chars_offset];
        if (next < FAST_LIMIT) {
          fast_expansions[codepoint] |= ContractionByte(
            static_cast<uint8_t>(next < 0x80 ? next : 0xC0 | (next >> 6)));
        }
      }
    }
  }
  const auto reorder_table = tailoring ? tailoring->reorder_table : nullptr;
  for (uint32_t lead = 0; lead < 256; lead++) {
    // the un-reordered primary determines whether the weight can be
    // compressed
    lead_bytes[lead] = static_cast<uint16_t>(
      (reorder_table ? reorder_table[lead] : lead) |
      (root.compressible_lead_byte[lead] ? COMPRESSIBLE_LEAD_BYTE : 0));
  }
  // the script reordering only remaps the lead byte of a primary weight, the
  // fast path handles it, the other settings change how the levels are written
  simple_settings = settings.strength == CollationStrength::TERTIARY &&
                    !settings.case_level &&
                    settings.case_first != CaseFirst::LOWER_FIRST &&
                    !settings.alternate_shifted && !settings.backward_secondary;
}

std::vector<std::string> Collator::GetCollations() {
  std::vector<std::string> result;
  result.reserve(collation_count);
  for (uint32_t i = 0; i < collation_count; i++) {
    result.emplace_back(collation_infos[i].name);
  }
  return result;
}

template<typename WRITER>
IRS_FORCE_INLINE bool Collator::AppendFast(std::string_view text,
                                           WRITER& writer) const {
  auto position = reinterpret_cast<const uint8_t*>(text.data());
  const auto end = position + text.size();
  while (position != end) {
    writer.ReserveBatch();
    const auto batch_end =
      position + std::min<idx_t>(static_cast<idx_t>(end - position),
                                 WRITER::BATCH_SIZE / 2);
    do {
      uint32_t codepoint = *position++;
      if (codepoint >= 0x80) {
        if (codepoint < 0xC2 || codepoint >= (0xC0 | (FAST_LIMIT >> 6)) ||
            position == end || !irs::utf8_utils::IsContinuation(*position)) {
          return false;
        }
        codepoint = ((codepoint & 0x1FU) << 6) | (*position++ & 0x3FU);
      }
      auto element = fast_elements[codepoint];
      if (element == 0) {
        return false;
      }
      auto expansion = fast_expansions[codepoint];
      if (StartsContraction(expansion)) {
        if (position != end && (expansion & ContractionByte(*position)) != 0) {
          return false;
        }
        expansion = 0;
      }
      for (; element != 0; element = std::exchange(expansion, 0)) {
        writer.Append(element);
      }
    } while (position < batch_end);
  }
  return true;
}

void Collator::GenerateElements(std::string_view input,
                                CollationBuffer& buffer) const {
  auto& text = buffer.text;
  irs::utf8_utils::DecodeReplacing(input, text);
  if (settings.normalization && !text::Normalizer::IsCanonicallyOrdered(text)) {
    text::Normalizer::Normalize(text::NormalizationForm::NFD, text.data(),
                                text.size(), buffer.scratch);
    text.swap(buffer.scratch);
  } else if (absl::c_any_of(text, text::Normalizer::IsHangulSyllable)) {
    text::Normalizer::DecomposeHangul(text, buffer.scratch);
    text.swap(buffer.scratch);
  }
  buffer.elements.clear();
  ElementGenerator generator(*this, buffer);
  generator.Generate(buffer.elements);
}

template<typename SETTINGS>
std::span<const uint8_t> Collator::WriteSortKey(const SETTINGS& level_settings,
                                                std::string_view text,
                                                CollationBuffer& buffer) const {
  SortKeyWriter<SETTINGS> writer(level_settings, lead_bytes, buffer);
  if (!AppendFast(text, writer)) {
    return WriteGeneralSortKey(level_settings, text, buffer);
  }
  return writer.Finish();
}

template<typename SETTINGS>
IRS_NO_INLINE std::span<const uint8_t> Collator::WriteGeneralSortKey(
  const SETTINGS& level_settings, std::string_view text,
  CollationBuffer& buffer) const {
  GenerateElements(text, buffer);
  SortKeyWriter<SETTINGS> writer(level_settings, lead_bytes, buffer);
  for (std::span<const collation_element_t> rest = buffer.elements;
       !rest.empty();) {
    const auto batch =
      rest.first(std::min<idx_t>(rest.size(), writer.BATCH_SIZE));
    rest = rest.subspan(batch.size());
    writer.ReserveBatch();
    for (const auto element : batch) {
      writer.Append(element);
    }
  }
  return writer.Finish();
}

std::span<const uint8_t> Collator::GetSortKey(std::string_view text,
                                              CollationBuffer& buffer) const {
  if (!simple_settings) {
    return WriteSortKey(LevelSettings{settings}, text, buffer);
  }
  if (settings.case_first == CaseFirst::UPPER_FIRST) {
    return WriteSortKey(SimpleLevelSettings<CaseFirst::UPPER_FIRST>{}, text,
                        buffer);
  }
  return WriteSortKey(SimpleLevelSettings<CaseFirst::DEFAULT>{}, text, buffer);
}

}  // namespace collation
}  // namespace duckdb
