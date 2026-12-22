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

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "iresearch/common/types/string_type.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/string.hpp"

namespace irs::ordering {

inline constexpr size_t kTextStep = 7;
inline constexpr uint64_t kTextGoesOn = kTextStep + 2;

namespace detail {

template<typename T>
IRS_FORCE_INLINE inline T LoadRaw(const char* from) {
  T value;
  std::memcpy(&value, from, sizeof value);
  return value;
}

}  // namespace detail

IRS_FORCE_INLINE inline uint64_t TextWord(std::string_view text, size_t at) {
  const size_t left = text.size() - std::min(at, text.size());
  return (HeadAt(ViewCast<byte_type>(text), at) & ~uint64_t{0xFF}) |
         (std::min(left, kTextStep + 1) + 1);
}

inline size_t BytesBeforeZero(uint64_t word) {
  constexpr uint64_t kLow = 0x7F7F7F7F7F7F7F7F;
  const uint64_t zeros = ~(((word & kLow) + kLow) | word | kLow);
  return static_cast<size_t>(std::countl_zero(zeros)) / 8;
}

IRS_FORCE_INLINE inline std::string_view TextAt(const void* string) {
  using duckdb::string_t;
  const auto* const bytes = static_cast<const char*>(string);
  const auto size = detail::LoadRaw<uint32_t>(bytes);
  return {size <= string_t::INLINE_LENGTH
            ? bytes + (string_t::HEADER_SIZE - string_t::PREFIX_BYTES)
            : detail::LoadRaw<const char*>(bytes + string_t::HEADER_SIZE),
          size};
}

IRS_FORCE_INLINE inline bytes_view PaddedText(std::string_view text) {
  static_assert(sizeof(uint64_t) <= duckdb::string_t::INLINE_BYTES);
  return ViewCast<byte_type>(
    std::string_view{text.data(), std::max(text.size(), sizeof(uint64_t))});
}

IRS_FORCE_INLINE inline uint64_t FirstTextWord(const void* string) {
  const std::string_view text = TextAt(string);
  return (HeadAt(PaddedText(text), 0) & ~uint64_t{0xFF}) |
         (std::min(text.size(), kTextStep + 1) + 1);
}

constexpr size_t WordsOfTexts(size_t longest) {
  return longest / sizeof(uint64_t) + 1;
}

template<size_t Words>
IRS_FORCE_INLINE inline std::array<uint64_t, Words> PackText(
  const duckdb::string_t& text) {
  const bytes_view bytes = PaddedText(text.AsView());
  std::array<uint64_t, Words> words;
  for (size_t i = 0; i < Words; ++i) {
    words[i] = HeadAt(bytes, i * sizeof(uint64_t));
  }
  words.back() |= text.GetSize();
  return words;
}

namespace detail {

template<typename Word>
IRS_FORCE_INLINE inline size_t SharedFrom(std::string_view lhs,
                                          std::string_view rhs, size_t at) {
  const Word differing =
    LoadRaw<Word>(lhs.data() + at) ^ LoadRaw<Word>(rhs.data() + at);
  return at + static_cast<size_t>(std::countr_zero(differing)) / 8;
}

template<typename Word>
IRS_FORCE_INLINE inline size_t SharedByWords(std::string_view lhs,
                                             std::string_view rhs, size_t known,
                                             size_t size) {
  for (; known + sizeof(Word) <= size; known += sizeof(Word)) {
    const size_t shared = SharedFrom<Word>(lhs, rhs, known);
    if (shared != known + sizeof(Word)) {
      return shared;
    }
  }
  return known >= size ? known
                       : SharedFrom<Word>(lhs, rhs, size - sizeof(Word));
}

}  // namespace detail

inline size_t SharedBytes(std::string_view lhs, std::string_view rhs,
                          size_t known, size_t size) {
  if (size >= sizeof(uint64_t)) {
    return detail::SharedByWords<uint64_t>(lhs, rhs, known, size);
  }
  if (size >= sizeof(uint32_t)) {
    return detail::SharedByWords<uint32_t>(lhs, rhs, known, size);
  }
  while (known < size && lhs[known] == rhs[known]) {
    ++known;
  }
  return known;
}

}  // namespace irs::ordering
