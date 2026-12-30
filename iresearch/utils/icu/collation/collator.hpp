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

// Implementation of the Unicode Collation Algorithm over the Unicode Consortium
// collation data, generating sort keys that are compatible with ICU.

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb::collation {

enum class CollationStrength : uint8_t {
  PRIMARY = 0,
  SECONDARY = 1,
  TERTIARY = 2,
  QUATERNARY = 3,
  IDENTICAL = 4,
};

enum class CaseFirst : uint8_t {
  DEFAULT = 0,
  LOWER_FIRST = 1,
  UPPER_FIRST = 2,
};

struct CollationSettings {
  CollationStrength strength = CollationStrength::TERTIARY;
  //! Whether to add a separate case level after the secondary level
  bool case_level = false;
  CaseFirst case_first = CaseFirst::DEFAULT;
  //! Whether variable (punctuation, symbol, ...) weights are shifted to the
  //! quaternary level
  bool alternate_shifted = false;
  //! Whether secondary weights are compared backwards, as in Canadian French
  bool backward_secondary = false;
  //! Whether text that is not in canonical order is normalized before it is
  //! collated
  bool normalization = false;
};

struct CollationInfo;
struct CollationRoot;
struct CollationTable;
struct CollationTailoring;
class ElementGenerator;

//! An index of the code points a locale tailors: a bitmap that rejects the
//! characters it does not tailor, and the range of the tailoring each block of
//! code points uses
struct TailoredBlocks {
  static constexpr uint32_t BITMAP_SHIFT = 6;
  static constexpr uint32_t BITMAP_COUNT = 0x110000 >> BITMAP_SHIFT;
  static constexpr uint32_t BOUND_SHIFT = 8;
  static constexpr uint32_t BOUND_COUNT = 0x110000 >> BOUND_SHIFT;

  //! Indexes the sorted code points of a tailoring
  void Build(const uint32_t* codepoints, uint32_t count);

  bool Contains(uint32_t codepoint) const {
    auto block = codepoint >> BITMAP_SHIFT;
    return (bitmap[block / 64] & (1ULL << (block % 64))) != 0;
  }
  //! The part of the tailoring that can hold the code point
  void GetRange(uint32_t codepoint, uint32_t& lower, uint32_t& upper) const {
    lower = bounds[codepoint >> BOUND_SHIFT];
    upper = bounds[(codepoint >> BOUND_SHIFT) + 1];
  }

  uint64_t bitmap[BITMAP_COUNT / 64] = {};
  std::vector<uint32_t> bounds;
};

//! The buffers a collator works in, reused across the strings of a vector so
//! that generating sort keys does not allocate for every string
struct CollationBuffer {
  size_t MemoryUsage() const noexcept {
    size_t usage = (text.capacity() + scratch.capacity()) * sizeof(uint32_t) +
                   elements.capacity() * sizeof(uint64_t) +
                   skipped.capacity() * sizeof(idx_t) + key.capacity();
    for (const auto& level : levels) {
      usage += level.capacity();
    }
    return usage;
  }

  //! the code points of the string
  irs::TrackedVector<uint32_t> text;
  //! the collation elements of the string
  irs::TrackedVector<uint64_t> elements;
  //! the sort key
  irs::ScratchVector<uint8_t> key;
  //! the levels of the sort key that are written after the primary level
  irs::ScratchVector<uint8_t> levels[4];
  irs::TrackedVector<uint32_t> scratch;
  irs::TrackedVector<idx_t> skipped;
};

//! A collator is immutable once it is created, so that it can be shared between
//! threads. The buffers it works in are passed in by the caller.
class Collator {
 public:
  explicit Collator(CollationSettings settings_p) : settings(settings_p) {
    BuildFastPath();
  }
  explicit Collator(const CollationInfo& info);

  //! The collator for a collation name such as "de" or "fr_ca", falling back to
  //! the root collation when the locale is unknown
  static const Collator& Get(std::string_view collation);

  //! The names of all collations, in sorted order
  static std::vector<std::string> GetCollations();

  //! The sort key of the given UTF-8 string, it is valid until the buffer is
  //! used again
  std::span<const uint8_t> GetSortKey(std::string_view text,
                                      CollationBuffer& buffer) const;

 private:
  friend class ElementGenerator;

  //! Fills the tables of the characters that map to one or two elements
  void BuildFastPath();
  //! Looks up the trie value of a code point, and the table it belongs to
  uint32_t LookupValue(const CollationRoot& root, uint32_t codepoint,
                       const CollationTable*& table) const;
  template<typename SETTINGS>
  std::span<const uint8_t> WriteSortKey(const SETTINGS& level_settings,
                                        std::string_view text,
                                        CollationBuffer& buffer) const;
  template<typename SETTINGS>
  std::span<const uint8_t> WriteGeneralSortKey(const SETTINGS& level_settings,
                                               std::string_view text,
                                               CollationBuffer& buffer) const;
  //! Appends the elements of a string of simple characters, returns false when
  //! the string contains a character that needs the general path
  template<typename WRITER>
  bool AppendFast(std::string_view text, WRITER& writer) const;
  void GenerateElements(std::string_view input, CollationBuffer& buffer) const;

 private:
  CollationSettings settings;
  //! Whether the levels of the sort key are written the way the root collation
  //! writes them
  bool simple_settings = false;
  //! The tailoring of the collation, or nullptr when it uses the root collation
  const CollationTailoring* tailoring = nullptr;
  //! The characters below this limit, Latin, Greek and Cyrillic, are collated
  //! without decomposing anything
  static constexpr uint32_t FAST_LIMIT = 0x540;
  //! The elements of every character below the limit, the first one is 0 when
  //! the character needs the general path and the second one is 0 when it has
  //! only one
  uint64_t fast_elements[FAST_LIMIT] = {};
  uint64_t fast_expansions[FAST_LIMIT] = {};
  //! The code point blocks the locale tailors
  TailoredBlocks tailored;
  //! The lead byte the locale moves every lead byte of a primary weight to, and
  //! whether the weights with this lead byte are compressed in a sort key
  uint16_t lead_bytes[256] = {};
};

}  // namespace duckdb::collation
