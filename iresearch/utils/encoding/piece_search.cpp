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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstring>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::encoding {
namespace {

using simd::U8x32;

IRS_FORCE_INLINE bool SameBytes(const byte_type* a, const byte_type* b,
                                size_t size) noexcept {
  const uint32_t differ =
    simd::MoveMask(simd::Load<U8x32>(a) != simd::Load<U8x32>(b));
  return (differ & LowBits(size)) == 0;
}

IRS_FORCE_INLINE uint64_t PlacesOf(const byte_type* needle,
                                   byte_type byte) noexcept {
  const uint64_t low = simd::MoveMask(simd::Load<U8x32>(needle) == byte);
  const uint64_t high = simd::MoveMask(simd::Load<U8x32>(needle + 32) == byte);
  return low | high << 32;
}

}  // namespace

IRS_FORCE_INLINE NeedleMarks::Kind NeedleMarks::Judge(
  const byte_type* piece, size_t size) const noexcept {
  const auto* const needle = _needle.data();
  const uint64_t inside = LowBits(_size) & ~(_prefix ? 0 : kFromStart);
  Kind kind;
  ForEachSetBit(PlacesOf(needle, piece[0]) & inside, [&](uint32_t cut) {
    const size_t rest = _size - cut;
    if (SameBytes(piece, needle + cut, std::min(size, rest))) {
      kind.rests |= uint64_t{1} << cut;
      kind.finishes |= uint64_t{size >= rest} << cut;
    }
  });
  if (_prefix) {
    return kind;
  }
  const uint64_t beginnings = inside & LowBits(std::min<size_t>(size + 1, 64));
  ForEachSetBit(PlacesOf(needle, piece[size - 1]) << 1 & beginnings,
                [&](uint32_t cut) {
                  if (SameBytes(piece + size - cut, needle, cut)) {
                    kind.ends |= uint64_t{1} << cut;
                  }
                });
  if (size >= _size) {
    const auto bytes = simd::Load<U8x32>(piece);
    const uint32_t places =
      simd::MoveMask(bytes == needle[0]) &
      simd::MoveMask(bytes == needle[_size - 1]) >> (_size - 1);
    ForEachSetBit(places & LowBits(size - _size + 1), [&](uint32_t at) {
      if (SameBytes(piece + at, needle, _size)) {
        kind.finishes |= kWithin;
      }
    });
  }
  return kind;
}

NeedleMarks::NeedleMarks(std::string_view needle, bool prefix,
                         const PoolView& pool)
  : _text{needle}, _prefix{prefix}, _size{std::min(needle.size(), kMost)} {
  SDB_ASSERT(_size != 0);
  needle.remove_prefix(prefix ? 0 : needle.size() - _size);
  std::memcpy(_needle.data(), needle.data(), _size);
  containers::FlatHashMap<Kind, uint16_t> known{{Kind{}, 0}};
  std::array<size_t, kMost> ending{};
  std::array<size_t, kMost> going_on{};
  for (const auto& group : pool.Groups()) {
    const auto* const bytes = pool.Bytes() + group.start;
    const auto size = static_cast<uint16_t>(group.size);
    for (size_t at = 0; at != group.end - group.first; ++at) {
      const auto kind = Judge(bytes + at * size, size);
      if (kind == Kind{}) {
        _of_pieces.push_back({.kind = 0, .size = size});
        continue;
      }
      const auto [place, fresh] =
        known.try_emplace(kind, static_cast<uint16_t>(_kinds.size()));
      if (fresh) {
        _kinds.push_back(kind);
      }
      _of_pieces.push_back({.kind = place->second, .size = size});
      ForEachSetBit(kind.ends, [&](uint32_t cut) { ++ending[cut]; });
      ForEachSetBit(kind.rests, [&](uint32_t cut) { ++going_on[cut]; });
    }
  }
  for (size_t cut = 1; cut != _size; ++cut) {
    auto& wanted = ending[cut] < going_on[cut] ? _wanted.ends : _wanted.rests;
    wanted |= uint64_t{1} << cut;
  }
  if (prefix) {
    _wanted = {.rests = kFromStart};
  }
  const auto wanted = absl::c_count_if(
    _of_pieces, [&](const Mark& mark) { return Wanted(mark); });
  _everywhere = static_cast<size_t>(wanted) > _of_pieces.size() / 16;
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
