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

uint32_t PairAt(const byte_type* bytes) noexcept {
  return bytes[0] | uint32_t{bytes[1]} << 8;
}

class PairSet {
 public:
  void Add(const byte_type* pair) noexcept {
    const uint32_t value = PairAt(pair);
    _words[value / 64] |= uint64_t{1} << value % 64;
  }

  bool Has(const byte_type* pair) const noexcept {
    const uint32_t value = PairAt(pair);
    return (_words[value / 64] >> value % 64 & 1) != 0;
  }

 private:
  std::array<uint64_t, 1024> _words{};
};

class PairFilter {
 public:
  static constexpr uint8_t kBuckets = 4;

  struct Found {
    uint32_t low;
    uint32_t high;
  };

  void Add(const byte_type* pair, uint32_t bucket) noexcept {
    for (size_t at = 0; at != 2; ++at) {
      _low[at][pair[at] & 15] |= static_cast<uint8_t>(1U << bucket);
      _high[at][pair[at] >> 4] |= static_cast<uint8_t>(1U << bucket);
    }
  }

  IRS_FORCE_INLINE Found At(const U8x32& first,
                            const U8x32& second) const noexcept {
    const auto hit = Of(0, first) & Of(1, second);
    return {simd::MoveMask((hit & uint8_t{0x0F}) != 0),
            simd::MoveMask((hit & uint8_t{0xF0}) != 0)};
  }

 private:
  IRS_FORCE_INLINE U8x32 Of(size_t at, const U8x32& bytes) const noexcept {
    return simd::Lookup16(_low[at], bytes & uint8_t{15}) &
           simd::Lookup16(_high[at], bytes >> 4);
  }

  std::array<simd::U8x16, 2> _low{};
  std::array<simd::U8x16, 2> _high{};
};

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
  const bool opens = prefix || _size != 1;
  const bool closes = !prefix && _size != 1;
  const uint64_t last = opens ? uint64_t{1} << (_size - 1) : 0;
  _kinds.assign(
    {Kind{}, Kind{.rests = last, .finishes = last},
     Kind{.ends = closes ? 2U : 0U},
     Kind{.ends = closes ? 2U : 0U, .rests = last, .finishes = last}});
  PairSet starts;
  PairSet ends;
  PairFilter pairs;
  uint32_t bucket = 0;
  for (size_t cut = prefix ? 0 : 1; cut + 1 < _size; ++cut) {
    starts.Add(_needle.data() + cut);
    pairs.Add(_needle.data() + cut, bucket++ % PairFilter::kBuckets);
  }
  for (size_t cut = 2; !prefix && cut < _size; ++cut) {
    ends.Add(_needle.data() + cut - 2);
    pairs.Add(_needle.data() + cut - 2,
              PairFilter::kBuckets + bucket++ % PairFilter::kBuckets);
  }
  _marks.resize(pool.Size());
  Touching touching;
  containers::FlatHashMap<Kind, uint16_t> known;
  for (size_t kind = 0; kind != _kinds.size(); ++kind) {
    known.try_emplace(_kinds[kind], static_cast<uint16_t>(kind));
  }
  const byte_type head = _needle[0];
  const byte_type tail = _needle[_size - 1];
  for (const auto& group : pool.Groups()) {
    const size_t size = group.size;
    std::fill(_marks.begin() + group.first, _marks.begin() + group.end,
              Mark{.kind = 0, .size = group.size, .wanted = false});
    const auto* const bytes = pool.Bytes() + group.start;
    auto* const marks = _marks.data() + group.first;
    const auto judge = [&](size_t at) {
      const auto* const piece = bytes + at * size;
      const auto kind = Judge(piece, size);
      if (kind == Kind{}) {
        return;
      }
      const auto [place, fresh] =
        known.try_emplace(kind, static_cast<uint16_t>(_kinds.size()));
      if (fresh) {
        _kinds.push_back(kind);
      }
      marks[at].kind = place->second;
      touching.pieces.push_back(group.first + static_cast<uint32_t>(at));
      touching.opening -= opens && piece[0] == tail ? 1 : 0;
      touching.closing -= closes && piece[size - 1] == head ? 1 : 0;
    };
    const size_t end = (group.end - group.first) * size;
    if (size == 1) {
      for (size_t at = 0; at != end; ++at) {
        touching.opening += opens && bytes[at] == tail ? 1 : 0;
        touching.closing += closes && bytes[at] == head ? 1 : 0;
        judge(at);
      }
      continue;
    }
    const auto starts_one = [&](const byte_type* piece) {
      return starts.Has(piece) || ends.Has(piece + size - 2);
    };
    constexpr size_t kStep = simd::kLanes<U8x32>;
    const bool inside = !prefix && size >= _size;
    uint32_t every = 1;
    for (size_t at = size; at < kStep; at += size) {
      every |= 1U << at;
    }
    size_t within = ~size_t{0};
    for (size_t at = 0, phase = 0; at < end; at += kStep) {
      const auto live =
        static_cast<uint32_t>(LowBits(std::min(kStep, end - at)));
      const auto here = simd::Load<U8x32>(bytes + at);
      const auto place_of = [&](size_t place) {
        return (place >= phase ? place - phase : place + size - phase);
      };
      const auto piece_of = [&](size_t place) {
        return static_cast<uint32_t>(at + place) / static_cast<uint32_t>(size);
      };
      const uint32_t firsts = every << place_of(0) & live;
      const uint32_t lasts = every << place_of(size - 1) & live;
      const auto [may_start, may_end] =
        pairs.At(here, simd::Load<U8x32>(bytes + at + 1));
      const uint32_t is_tail = opens ? simd::MoveMask(here == tail) : 0;
      const uint32_t is_head = simd::MoveMask(here == head);
      ForEachSetBit(is_tail & firsts, [&](uint32_t bit) {
        marks[piece_of(bit)].kind |= 1;
        ++touching.opening;
      });
      ForEachSetBit(closes ? is_head & lasts : 0, [&](uint32_t bit) {
        auto& kind = marks[piece_of(bit)].kind;
        kind |= kind < 4 ? 2 : 0;
        ++touching.closing;
      });
      ForEachSetBit(may_start & firsts, [&](uint32_t bit) {
        if (starts.Has(bytes + at + bit)) {
          judge(piece_of(bit));
        }
      });
      const uint32_t before_last = every << place_of(size - 2) & live;
      ForEachSetBit(may_end & before_last, [&](uint32_t bit) {
        const size_t piece = piece_of(bit);
        if (ends.Has(bytes + at + bit) && !starts.Has(bytes + piece * size)) {
          judge(piece);
        }
      });
      if (inside) {
        const uint32_t whole =
          is_head & live &
          simd::MoveMask(simd::Load<U8x32>(bytes + at + _size - 1) == tail);
        ForEachSetBit(whole, [&](uint32_t bit) {
          const size_t piece = piece_of(bit);
          if (at + bit + _size <= (piece + 1) * size && piece != within &&
              !starts_one(bytes + piece * size)) {
            within = piece;
            judge(piece);
          }
        });
      }
      phase = (phase + kStep) % size;
    }
  }
  Want(touching);
}

void NeedleMarks::Want(const Touching& touching) {
  constexpr uint16_t kSingles = 4;
  if (_prefix) {
    _wanted = {.rests = kFromStart};
  } else {
    std::array<size_t, kMost> ending{};
    std::array<size_t, kMost> going_on{};
    going_on[_size - 1] = touching.opening;
    ending[1] = touching.closing;
    for (const uint32_t id : touching.pieces) {
      const auto& kind = KindOf(_marks[id]);
      ForEachSetBit(kind.ends, [&](uint32_t cut) { ++ending[cut]; });
      ForEachSetBit(kind.rests, [&](uint32_t cut) { ++going_on[cut]; });
    }
    for (size_t cut = 1; cut != _size; ++cut) {
      auto& wanted = ending[cut] < going_on[cut] ? _wanted.ends : _wanted.rests;
      wanted |= uint64_t{1} << cut;
    }
  }
  const auto wants = [&](const Kind& kind) {
    return ((kind.ends & _wanted.ends) | (kind.rests & _wanted.rests) |
            (kind.finishes & _wanted.finishes)) != 0;
  };
  const auto take = [&](uint32_t id) {
    auto& mark = _marks[id];
    if (!mark.wanted && wants(KindOf(mark))) {
      mark.wanted = true;
      _wanted_pieces.push_back(id);
    }
  };
  for (const uint32_t id : touching.pieces) {
    take(id);
  }
  if (wants(_kinds[1]) || wants(_kinds[2])) {
    for (uint32_t id = 0; id != _marks.size(); ++id) {
      if (_marks[id].kind != 0 && _marks[id].kind < kSingles) {
        take(id);
      }
    }
  }
  std::sort(_wanted_pieces.begin(), _wanted_pieces.end());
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
