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

// Canonical decomposition (NFD) of the text that is collated.

#include <span>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {
namespace collation {

class Normalizer {
 public:
  //! What the decoded text contains, so that the passes over it can be skipped
  enum TextFlags : uint32_t {
    TEXT_HAS_HANGUL = 1,  // a Hangul syllable, which is always decomposed
    TEXT_HAS_MARKS = 2,   // a character that can carry a combining class
  };

  //! Decodes UTF-8 into code points, invalid bytes are decoded as U+FFFD
  static uint32_t Decode(const char* data, idx_t size,
                         irs::TrackedVector<uint32_t>& result);
  //! Whether the combining marks in the text are in canonical order
  static bool IsFCD(std::span<const uint32_t> text);
  //! Replaces the text with its canonical decomposition (NFD)
  static void Decompose(irs::TrackedVector<uint32_t>& text,
                        irs::TrackedVector<uint32_t>& scratch);
  //! Decomposes Hangul syllables into jamo, which are always collated
  //! separately
  static void DecomposeHangul(irs::TrackedVector<uint32_t>& text,
                              irs::TrackedVector<uint32_t>& scratch);
  //! The canonical combining class of a code point
  static uint8_t CombiningClass(uint32_t codepoint);
};

}  // namespace collation
}  // namespace duckdb
