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

#include "iresearch/utils/encoding/piece_search.hpp"

#include <algorithm>
#include <bit>
#include <cstring>
#include <utility>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

namespace irs::encoding {
namespace {

constexpr uint64_t LowBytes(size_t bytes) noexcept {
  return bytes == 0 ? 0 : ~uint64_t{0} >> (64 - 8 * bytes);
}

}  // namespace

IRS_FORCE_INLINE NeedleMarks::Mark NeedleMarks::Judge(
  const byte_type* piece, size_t size) const noexcept {
  const auto head = ReadAs<uint64_t>(piece);
  const uint64_t tail = size >= sizeof(tail)
                          ? ReadAs<uint64_t>(piece + size - sizeof(tail))
                          : head << (64 - 8 * size);
  const uint32_t known = (1U << _size) - 1;
  const uint32_t rests =
    simd::MoveMask(((_rests ^ head) & _rest_masks[std::min(size, kMost)]) == 0);
  const uint32_t ends = simd::MoveMask(((_starts ^ tail) & _start_masks) == 0) &
                        ((2U << std::min(size, kMost)) - 1);
  bool contains = false;
  if (size >= _size) {
    uint32_t places = 0;
    const auto first = static_cast<uint8_t>(_needle);
    const auto last = static_cast<uint8_t>(_needle >> 8 * (_size - 1));
    const auto bytes = simd::Load<simd::U8x32>(piece);
    places = simd::MoveMask(bytes == first) &
             simd::MoveMask(bytes == last) >> (_size - 1);
    for (places &= (2U << (size - _size)) - 1; places != 0 && !contains;
         places &= places - 1) {
      const auto at = static_cast<size_t>(std::countr_zero(places));
      contains =
        ((ReadAs<uint64_t>(piece + at) ^ _needle) & LowBytes(_size)) == 0;
    }
  }
  const uint32_t finishing = size >= _size ? ~0U : ~0U << (_size - size);
  return {.ends = static_cast<uint8_t>(ends & known & ~1U),
          .rests = static_cast<uint8_t>(rests & known & ~1U),
          .finishes = static_cast<uint8_t>((rests & known & ~1U & finishing) |
                                           (contains ? kWithin : 0U)),
          .size = static_cast<uint8_t>(size)};
}

NeedleMarks::NeedleMarks(std::string_view needle, const PoolView& pool)
  : _text{needle}, _size{std::min(needle.size(), kMost)} {
  SDB_ASSERT(_size != 0);
  needle.remove_prefix(needle.size() - _size);
  std::memcpy(&_needle, needle.data(), _size);
  for (size_t state = 0; state != _size; ++state) {
    _rests[state] = _needle >> 8 * state;
    _starts[state] =
      state == 0 ? 0 : (_needle & LowBytes(state)) << (64 - 8 * state);
    _start_masks[state] = state == 0 ? 0 : LowBytes(state) << (64 - 8 * state);
    for (size_t size = 0; size != _rest_masks.size(); ++size) {
      _rest_masks[size][state] = LowBytes(std::min(size, _size - state));
    }
  }
  std::array<size_t, kMost> ending{};
  std::array<size_t, kMost> going_on{};
  for (const auto& group : pool.Groups()) {
    const auto* const bytes = pool.Bytes() + group.start;
    for (size_t at = 0; at != group.end - group.first; ++at) {
      const auto mark = Judge(bytes + at * group.size, group.size);
      _of_pieces.push_back(mark);
      ForEachSetBit(mark.ends, [&](uint32_t state) { ++ending[state]; });
      ForEachSetBit(mark.rests, [&](uint32_t state) { ++going_on[state]; });
    }
  }
  for (size_t state = 1; state != _size; ++state) {
    auto& wanted =
      ending[state] < going_on[state] ? _wanted.ends : _wanted.rests;
    wanted |= static_cast<uint8_t>(1U << state);
  }
}

PieceSearch::PieceSearch(std::shared_ptr<const NeedleMarks> needle,
                         const PieceTable& table)
  : _needle{std::move(needle)} {
  const auto ids = table.Ids();
  _marks.resize(ids.size());
  for (size_t code = 0; code != ids.size(); ++code) {
    _marks[code] = _needle->Of(ids[code]);
    if (_needle->Wanted(_marks[code])) {
      _wanted.push_back(static_cast<uint16_t>(code));
    }
  }
  if (!Nowhere() && !Everywhere()) {
    _set.Set(_wanted);
  }
}

}  // namespace irs::encoding
