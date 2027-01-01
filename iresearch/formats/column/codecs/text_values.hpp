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

#include <cstdint>
#include <cstring>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/encoding/text_pages.hpp"

namespace irs::codecs {

inline constexpr size_t kTextRoom = encoding::kReadRoom;

IRS_FORCE_INLINE inline duckdb::string_t TextAt(const char* at, uint32_t size,
                                                const char* home) noexcept {
  using duckdb::string_t;
  static_assert(sizeof(string_t) == 2 * sizeof(uint64_t));
  struct Words {
    uint64_t head;
    uint64_t rest;
  };
  uint32_t first;
  uint64_t next;
  std::memcpy(&first, at, sizeof(first));
  std::memcpy(&next, at + sizeof(first), sizeof(next));
  const bool inlined = size <= string_t::INLINE_LENGTH;
  const uint64_t kept_first =
    size >= 4 ? ~uint32_t{0} : (uint32_t{1} << 8 * size) - 1;
  const uint64_t kept_next =
    size >= 12 ? ~uint64_t{0}
               : (uint64_t{1} << 8 * (size > 4 ? size - 4 : 0)) - 1;
  const Words words{
    .head = size | (first & kept_first) << 32,
    .rest = inlined ? next & kept_next : reinterpret_cast<uint64_t>(home)};
  return std::bit_cast<string_t>(words);
}

IRS_FORCE_INLINE inline void TextsAt(const char* bytes, const uint32_t* ends,
                                     size_t count, const char* home,
                                     duckdb::string_t* out) noexcept {
  for (size_t i = 0; i != count; ++i) {
    out[i] = TextAt(bytes + ends[i], ends[i + 1] - ends[i], home + ends[i]);
  }
}

}  // namespace irs::codecs
