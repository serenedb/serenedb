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
#include <cstring>
#include <numeric>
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

IRS_FORCE_INLINE uint32_t PlacesIn(const byte_type* piece, byte_type first,
                                   byte_type last, size_t size) noexcept {
  const auto bytes = simd::Load<U8x32>(piece);
  return simd::MoveMask(bytes == first) &
         simd::MoveMask(bytes == last) >> (size - 1);
}

class PairSet {
 public:
  void Add(const byte_type* pair) noexcept { Put(Of(pair)); }

  void AddFirst(byte_type first) noexcept {
    for (uint32_t second = 0; second != 256; ++second) {
      Put(first | second << 8);
    }
  }

  void AddSecond(byte_type second) noexcept {
    std::fill_n(_words.data() + second * 4, 4, ~uint64_t{0});
  }

  IRS_FORCE_INLINE uint64_t Has(const byte_type* pair) const noexcept {
    const uint32_t value = Of(pair);
    return _words[value / 64] >> value % 64 & 1;
  }

 private:
  static uint32_t Of(const byte_type* pair) noexcept {
    return pair[0] | uint32_t{pair[1]} << 8;
  }

  void Put(uint32_t value) noexcept {
    _words[value / 64] |= uint64_t{1} << value % 64;
  }

  std::array<uint64_t, 1024> _words{};
};

template<bool kInside>
size_t MayTouch(const byte_type* piece, const PoolView::Group& group,
                const PairSet& starts, const PairSet& ends,
                std::span<const byte_type> needle, uint32_t* pieces) noexcept {
  const size_t size = group.size;
  size_t some = 0;
  for (uint32_t id = group.first; id != group.end; ++id, piece += size) {
    uint64_t may = starts.Has(piece) | ends.Has(piece + size - 2);
    if constexpr (kInside) {
      may |= PlacesIn(piece, needle.front(), needle.back(), needle.size());
    }
    pieces[some] = id;
    some += may != 0;
  }
  return some;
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
    const uint32_t places =
      PlacesIn(piece, needle[0], needle[_size - 1], _size);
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
  PairSet starts;
  PairSet ends;
  for (size_t cut = prefix ? 0 : 1; cut + 1 < _size; ++cut) {
    starts.Add(_needle.data() + cut);
  }
  starts.AddFirst(_needle[_size - 1]);
  if (!prefix) {
    ends.AddSecond(_needle[0]);
    for (size_t cut = 2; cut < _size; ++cut) {
      ends.Add(_needle.data() + cut - 2);
    }
  }
  _marks.resize(pool.Size());
  containers::FlatHashMap<Kind, uint16_t> known{{Kind{}, 0}};
  ScratchVector<uint32_t> pieces(pool.Size() + 1);
  size_t touching = 0;
  for (const auto& group : pool.Groups()) {
    const size_t size = group.size;
    std::fill(_marks.begin() + group.first, _marks.begin() + group.end,
              Mark{.kind = 0, .size = group.size, .wanted = false});
    const auto* const bytes = pool.Bytes() + group.start;
    auto* const some = pieces.data() + touching;
    size_t count = group.end - group.first;
    if (size == 1) {
      std::iota(some, some + count, group.first);
    } else {
      const auto may_touch =
        !prefix && size >= _size ? &MayTouch<true> : &MayTouch<false>;
      count = may_touch(bytes, group, starts, ends,
                        std::span{_needle}.first(_size), some);
    }
    for (size_t i = 0; i != count; ++i) {
      const uint32_t id = some[i];
      const auto kind = Judge(bytes + (id - group.first) * size, size);
      if (kind == Kind{}) {
        continue;
      }
      const auto [place, fresh] =
        known.try_emplace(kind, static_cast<uint16_t>(_kinds.size()));
      if (fresh) {
        _kinds.push_back(kind);
      }
      _marks[id].kind = place->second;
      pieces[touching++] = id;
    }
  }
  Want({pieces.data(), touching});
}

void NeedleMarks::Want(std::span<const uint32_t> touching) {
  if (_prefix) {
    _wanted = {.rests = kFromStart};
  } else {
    std::array<size_t, kMost> ending{};
    std::array<size_t, kMost> going_on{};
    for (const uint32_t id : touching) {
      const auto& kind = KindOf(_marks[id]);
      ForEachSetBit(kind.ends, [&](uint32_t cut) { ++ending[cut]; });
      ForEachSetBit(kind.rests, [&](uint32_t cut) { ++going_on[cut]; });
    }
    for (size_t cut = 1; cut != _size; ++cut) {
      auto& wanted = ending[cut] < going_on[cut] ? _wanted.ends : _wanted.rests;
      wanted |= uint64_t{1} << cut;
    }
  }
  for (const uint32_t id : touching) {
    auto& mark = _marks[id];
    const auto& kind = KindOf(mark);
    mark.wanted = ((kind.ends & _wanted.ends) | (kind.rests & _wanted.rests) |
                   (kind.finishes & _wanted.finishes)) != 0;
    if (mark.wanted) {
      _wanted_pieces.push_back(id);
    }
  }
  _everywhere = _wanted_pieces.size() > _marks.size() / 16;
}

PieceSearch::PieceSearch(std::shared_ptr<const NeedleMarks> needle,
                         const PieceTable& table)
  : _needle{std::move(needle)}, _ids{table.Ids()} {
  constexpr size_t kPerLookup = 16;
  const auto pieces = _needle->WantedPieces();
  std::vector<uint16_t> wanted;
  if (pieces.size() * table.Codes().Bins() * kPerLookup < _ids.size()) {
    table.CodesOf(pieces, wanted);
  } else {
    for (size_t code = 0; code != _ids.size(); ++code) {
      if (MarkOf(static_cast<uint16_t>(code)).wanted) {
        wanted.push_back(static_cast<uint16_t>(code));
      }
    }
  }
  _wanted = wanted.size();
  if (!Nowhere() && !Everywhere()) {
    _set.Set(wanted);
  }
}

}  // namespace irs::encoding
