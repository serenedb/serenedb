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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

namespace irs::encoding {
namespace {

inline constexpr size_t kTogether = 32;
inline constexpr uint32_t kStates = 0xFF;
inline constexpr unsigned kRestShift = 8;

constexpr uint64_t LowBytes(size_t bytes) noexcept {
  return bytes == 0 ? 0 : ~uint64_t{0} >> (64 - 8 * bytes);
}

}  // namespace

template<size_t kStride>
IRS_FORCE_INLINE PieceSearch::Mark PieceSearch::MarkOf(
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
    if constexpr (kStride == kPieceReach) {
      const auto bytes = simd::Load<simd::U8x32>(piece);
      places = simd::MoveMask(bytes == first) &
               simd::MoveMask(bytes == last) >> (_size - 1);
    } else {
      const auto bytes = simd::Load<simd::U8x16>(piece);
      places = uint32_t{simd::MoveMask(bytes == first)} &
               uint32_t{simd::MoveMask(bytes == last)} >> (_size - 1);
    }
    for (places &= (2U << (size - _size)) - 1; places != 0 && !contains;
         places &= places - 1) {
      const auto at = static_cast<size_t>(std::countr_zero(places));
      contains =
        ((ReadAs<uint64_t>(piece + at) ^ _needle) & LowBytes(_size)) == 0;
    }
  }
  return static_cast<Mark>(((rests & known & ~1U) | (contains ? 1U : 0U))
                             << kRestShift |
                           (ends & known));
}

PieceSearch::PieceSearch(std::string_view needle, const PieceTable& table)
  : _size{std::min(needle.size(), kMost)},
    _rows{table.Rows()},
    _stride{table.Wide() ? kPieceReach : 16},
    _marks(table.Size()) {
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
  const auto mark = [&]<size_t kStride> {
    for (size_t code = 0; code != _marks.size(); ++code) {
      const auto* const piece = _rows + code * kStride;
      _marks[code] =
        MarkOf<kStride>(piece, PieceTable::SizeOf<kStride>(_rows, code));
    }
  };
  if (table.Wide()) {
    mark.template operator()<kPieceReach>();
  } else {
    mark.template operator()<16>();
  }
}

bool PieceSearch::Follow(const uint16_t* codes, size_t at, size_t count,
                         size_t shared, uint32_t states,
                         uint32_t& open) const noexcept {
  for (; at != count && states != 0; ++at) {
    const size_t code = codes[at];
    const size_t size = _rows[code * _stride + _stride - 1];
    states &= uint32_t{_marks[code]} >> kRestShift;
    const uint32_t whole =
      size >= _size ? kStates : kStates << (_size - size) & kStates;
    if ((states & (whole | 1)) != 0) {
      return true;
    }
    states = states << size & kStates;
    open |= at < shared ? states : 0;
  }
  return false;
}

bool PieceSearch::MayContain(const uint16_t* codes, size_t shared,
                             size_t count) const noexcept {
  const auto* const marks = _marks.data();
  uint32_t open = 1;
  uint32_t before = 0;
  for (size_t at = 0; at < count; at += kTogether) {
    const size_t end = std::min(at + kTogether, count);
    if (at < shared) {
      for (size_t i = at; i != end; ++i) {
        open |= marks[codes[i]] & kStates;
      }
    }
    const uint32_t first = before;
    uint32_t found = 0;
    for (size_t i = at; i != end; ++i) {
      const uint32_t mark = marks[codes[i]];
      found |= (before | open) & mark >> kRestShift;
      before = mark;
    }
    if (found == 0) {
      continue;
    }
    uint32_t last = first;
    for (size_t i = at; i != end; ++i) {
      const uint32_t mark = marks[codes[i]];
      const uint32_t states = (last & kStates) | open;
      if ((states & mark >> kRestShift) != 0 &&
          Follow(codes, i, count, shared, states, open)) {
        return true;
      }
      last = mark;
    }
  }
  return false;
}

}  // namespace irs::encoding
