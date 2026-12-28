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

#include <algorithm>
#include <bit>
#include <utility>

#include "iresearch/utils/bits/swar.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

inline uint64_t Utf8ContinuationBytes(uint64_t word) {
  return word & ~(word << 1) & SwarWord::MSB;
}

inline idx_t Utf8CharacterCount(const char* input, idx_t n) {
  idx_t continuation = 0;
  idx_t i = 0;
  for (; i + SwarWord::SIZE <= n; i += SwarWord::SIZE) {
    continuation += std::popcount(
      Utf8ContinuationBytes(Load<uint64_t>(const_data_ptr_cast(input + i))));
  }
  if (i == n) {
    return n - continuation;
  }
  if (n >= SwarWord::SIZE) {
    const auto unseen = ~uint64_t(0) << ((SwarWord::SIZE - (n - i)) * 8);
    const auto last =
      Load<uint64_t>(const_data_ptr_cast(input + n - SwarWord::SIZE));
    return n - continuation -
           std::popcount(Utf8ContinuationBytes(last) & unseen);
  }
  for (; i < n; i++) {
    continuation += irs::utf8_utils::IsContinuation(input[i]);
  }
  return n - continuation;
}

inline idx_t Utf8CharacterOffset(const char* data, idx_t size, idx_t chars) {
  auto ascii = irs::utf8_utils::AsciiPrefix(data, std::min(size, chars));
  if (ascii == chars) {
    return chars;
  }
  idx_t seen = ascii;
  for (idx_t i = ascii; i < size; i++) {
    if (!irs::utf8_utils::IsContinuation(data[i])) {
      if (seen == chars) {
        return i;
      }
      seen++;
    }
  }
  return size;
}

inline std::pair<idx_t, idx_t> Utf8PrefixCount(const idx_t len,
                                               const char* data,
                                               const idx_t size) {
  if (size <= len) {
    return std::pair<idx_t, idx_t>(size, Utf8CharacterCount(data, size));
  }
  auto nbytes = Utf8CharacterOffset(data, size, len);
  return std::pair<idx_t, idx_t>(
    nbytes, nbytes == size ? Utf8CharacterCount(data, size) : len);
}

}  // namespace duckdb
