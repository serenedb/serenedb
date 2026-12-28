////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/internal/endian.h>
#include <absl/hash/hash.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

#include "absl/strings/match.h"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/string/char_traits.hpp"

namespace irs {

// NOLINTBEGIN
template<typename Char, typename Allocator = std::allocator<Char>>
using basic_string = std::basic_string<Char, irs::char_traits<Char>, Allocator>;
template<typename Char>
using basic_string_view = std::basic_string_view<Char, irs::char_traits<Char>>;

using bstring = basic_string<byte_type>;
using bytes_view = basic_string_view<byte_type>;
// NOLINTEND

template<typename Char>
constexpr bool IsNull(basic_string_view<Char> str) noexcept {
  return !str.data();
}

template<typename ElemDst, typename ElemSrc>
constexpr inline basic_string_view<ElemDst> ViewCast(
  basic_string_view<ElemSrc> src) noexcept {
  // static_assert(!std::is_same_v<ElemDst, ElemSrc>);
  static_assert(sizeof(ElemDst) == sizeof(ElemSrc));

  return {reinterpret_cast<const ElemDst*>(src.data()), src.size()};
}

template<typename Char>
inline size_t CommonPrefixLength(basic_string_view<Char> lhs,
                                 basic_string_view<Char> rhs) noexcept {
  return absl::FindLongestCommonPrefix(ViewCast<char>(lhs), ViewCast<char>(rhs))
    .size();
}

namespace detail {

inline uint64_t ShortHead(const byte_type* bytes, size_t size) noexcept {
  if (size >= sizeof(uint32_t)) {
    const uint64_t first = absl::big_endian::Load32(bytes);
    const uint64_t last =
      absl::big_endian::Load32(bytes + size - sizeof(uint32_t));
    return first << 32 | last << (64 - 8 * size);
  }
  if (size == 0) {
    return 0;
  }
  const auto byte = [&](size_t at) {
    return uint64_t{bytes[at]} << (56 - 8 * at);
  };
  return byte(0) | byte(size / 2) | byte(size - 1);
}

}  // namespace detail

IRS_FORCE_INLINE inline uint64_t HeadAt(bytes_view key, size_t skip) noexcept {
  constexpr size_t kWord = sizeof(uint64_t);
  const size_t offset = std::min(skip, key.size());
  if (key.size() < kWord) {
    return detail::ShortHead(key.data() + offset, key.size() - offset);
  }
  const size_t from = std::min(offset, key.size() - kWord);
  const size_t skipped = offset - from;
  return absl::big_endian::Load64(key.data() + from)
         << 4 * skipped << 4 * skipped;
}

}  // namespace irs
namespace absl::hash_internal {

// std or absl::hash_internal required because these classes in std

template<typename H>
H AbslHashValue(H h, irs::bytes_view str) {
  return H::combine(std::move(h), irs::ViewCast<char>(str));
}

template<typename H>
H AbslHashValue(H h, const irs::bstring& str) {
  return AbslHashValue(std::move(h), irs::bytes_view{str});
}

}  // namespace absl::hash_internal
