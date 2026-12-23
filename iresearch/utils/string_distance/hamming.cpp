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

#include <simdutf.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/string_distance.hpp"
#include "iresearch/utils/string_distance/edit_kernels.hpp"
#include "iresearch/utils/string_distance/lanes.hpp"
#include "iresearch/utils/string_distance/scratch.hpp"
#include "iresearch/utils/string_distance/units.hpp"

#pragma clang diagnostic ignored "-Wpsabi"

namespace irs::string_distance {
namespace {

struct Comparison {
  int64_t different = 0;
  bool wide = false;
};

template<typename Unit, bool kLower = false>
IRS_FORCE_INLINE Comparison Compare(const Unit* IRS_RESTRICT a,
                                    const Unit* IRS_RESTRICT b,
                                    size_t size) noexcept {
  using Lane = WordOf<sizeof(Unit)>;
  using Block = simd::Vec<Lane, kBlock / sizeof(Unit)>;
  constexpr size_t kRun = 128 / sizeof(Unit);
  const auto unit_of = [](Unit unit) IRS_FORCE_INLINE {
    return kLower && static_cast<Lane>(unit - 'A') <= 'Z' - 'A'
             ? static_cast<Unit>(unit | 0x20)
             : unit;
  };
  Comparison result;
  size_t at = 0;
  for (; at + kRun <= size; at += kRun) {
    Lane different = 0;
    Lane seen = 0;
    for (size_t i = 0; i < kRun; ++i) {
      different += unit_of(a[at + i]) != unit_of(b[at + i]);
      seen |= a[at + i] | b[at + i];
    }
    result.different += different;
    result.wide |= seen >= kNonAscii;
  }
  constexpr size_t kStep = simd::kLanes<Block>;
  simd::U8x16 seen{};
  const auto compare = [&](const simd::U8x16& x,
                           const simd::U8x16& y) IRS_FORCE_INLINE {
    seen |= x | y;
    return uint32_t{
      simd::MoveMask(std::bit_cast<Block>(kLower ? ToLower(x) : x) !=
                     std::bit_cast<Block>(kLower ? ToLower(y) : y))};
  };
  if (size < kStep) {
    const auto load = [&](const Unit* units) IRS_FORCE_INLINE {
      return LoadBlock(reinterpret_cast<const uint8_t*>(units),
                       size * sizeof(Unit), 0);
    };
    result.different = std::popcount(compare(load(a), load(b)));
  } else if (at != size) {
    const auto load = [&](const Unit* units, size_t from) IRS_FORCE_INLINE {
      return simd::Load<simd::U8x16>(units + from);
    };
    for (; at + kStep < size; at += kStep) {
      result.different += std::popcount(compare(load(a, at), load(b, at)));
    }
    const size_t last = size - kStep;
    result.different +=
      std::popcount(compare(load(a, last), load(b, last)) >> (at - last));
  }
  result.wide |= simd::AnyHighBit(seen);
  return result;
}

constexpr int64_t kMisaligned = -1;

struct ByteMasks {
  uint64_t different = 0;
  uint64_t a = 0;
  uint64_t b = 0;

  template<typename Block>
  IRS_FORCE_INLINE static ByteMasks Of(const Block& a,
                                       const Block& b) noexcept {
    using Signed = simd::Vec<int8_t, sizeof(Block)>;
    constexpr auto kLeast = static_cast<int8_t>(0xC0);
    return {.different = simd::MoveMask(a != b),
            .a = simd::MoveMask(std::bit_cast<Signed>(a) < kLeast),
            .b = simd::MoveMask(std::bit_cast<Signed>(b) < kLeast)};
  }

  IRS_FORCE_INLINE void Add(const ByteMasks& masks, size_t at) noexcept {
    different |= masks.different << at;
    a |= masks.a << at;
    b |= masks.b << at;
  }
};

struct CharacterCount {
  int64_t different = 0;
  uint64_t changed = 0;
  uint64_t carry = 0;

  IRS_FORCE_INLINE void Add(uint64_t bytes, uint64_t continuation) noexcept {
    const uint64_t behind = bytes << 1 | changed;
    changed = bytes >> (kWordBits - 1);
    unsigned long long overflow;
    const uint64_t reached =
      __builtin_addcll(behind & continuation, continuation, carry, &overflow);
    carry = overflow;
    different += std::popcount((reached | behind) & ~continuation);
  }

  int64_t Finish() const noexcept {
    return different + static_cast<int64_t>(carry | changed);
  }
};

IRS_FORCE_INLINE ByteMasks MasksOf(const uint8_t* a, const uint8_t* b,
                                   size_t size) noexcept {
  ByteMasks masks;
  const auto ends = [&]<typename Block> IRS_FORCE_INLINE {
    const size_t last = size - sizeof(Block);
    masks = ByteMasks::Of(simd::Load<Block>(a), simd::Load<Block>(b));
    masks.Add(
      ByteMasks::Of(simd::Load<Block>(a + last), simd::Load<Block>(b + last)),
      last);
  };
  if (size >= sizeof(simd::U8x32)) {
    ends.template operator()<simd::U8x32>();
  } else if (size >= kBlock) {
    ends.template operator()<simd::U8x16>();
  } else {
    masks = ByteMasks::Of(LoadBlock(a, size, 0), LoadBlock(b, size, 0));
  }
  return masks;
}

IRS_FORCE_INLINE int64_t CompareAligned(const uint8_t* a, const uint8_t* b,
                                        size_t size) noexcept {
  CharacterCount count;
  size_t at = 0;
  for (; at + kWordBits < size; at += kWordBits) {
    const auto masks =
      ByteMasks::Of(simd::Load<Bytes>(a + at), simd::Load<Bytes>(b + at));
    if (masks.a != masks.b) {
      return kMisaligned;
    }
    count.Add(masks.different, masks.a);
  }
  const auto masks = MasksOf(a + at, b + at, size - at);
  if (masks.a != masks.b) {
    return kMisaligned;
  }
  count.Add(masks.different, masks.a);
  return count.Finish();
}

bool IsClean(std::string_view text, uint8_t largest) noexcept {
  constexpr std::string_view kReplacement = "\xEF\xBF\xBD";
  return simdutf::validate_utf8(text.data(), text.size()) &&
         (largest < static_cast<uint8_t>(kReplacement[0]) ||
          !text.contains(kReplacement));
}

constexpr size_t kMostPlanes = 4;

constexpr auto kRanks = [] {
  std::array<std::array<uint8_t, kBlock / 2>, 256> ranks{};
  for (size_t mask = 0; mask < ranks.size(); ++mask) {
    for (size_t bit = 0; bit < ranks[mask].size(); ++bit) {
      ranks[mask][bit] =
        static_cast<uint8_t>(std::popcount(mask & ((size_t{1} << bit) - 1)));
    }
  }
  return ranks;
}();

template<size_t kCount>
struct SplitBlock {
  std::array<simd::U8x16, kCount> planes;
  uint32_t starts;
  std::array<uint32_t, 2> counts;

  template<typename At>
  IRS_FORCE_INLINE SplitBlock(At&& at, uint32_t inside) noexcept {
    constexpr auto kLeast = static_cast<int8_t>(0xC0);
    planes[0] = at.template operator()<0>();
    const auto first = std::bit_cast<simd::I8x16>(planes[0]) >= kLeast;
    starts = simd::MoveMask(first) & inside;
    counts = {static_cast<uint32_t>(std::popcount(starts & 0xFF)),
              static_cast<uint32_t>(std::popcount(starts >> 8))};
    simd::I8x16 belongs = std::bit_cast<simd::I8x16>(planes[0]) < 0;
    [&]<int... I>(std::integer_sequence<int, I...>) IRS_FORCE_INLINE {
      const auto split = [&]<int kAt> IRS_FORCE_INLINE {
        const simd::U8x16 bytes = at.template operator()<kAt>();
        belongs &= std::bit_cast<simd::I8x16>(bytes) < kLeast;
        planes[kAt] = bytes & std::bit_cast<simd::U8x16>(belongs);
      };
      (split.template operator()<I + 1>(), ...);
    }(std::make_integer_sequence<int, kCount - 1>{});
  }

  IRS_FORCE_INLINE uint32_t Count() const noexcept {
    return counts[0] + counts[1];
  }
};

template<size_t kCount, typename F>
IRS_FORCE_INLINE size_t ForEachSplit(std::span<const uint8_t> text,
                                     F&& f) noexcept {
  const uint8_t* const data = text.data();
  const size_t size = text.size();
  size_t at = 0;
  for (; at + kBlock + kCount - 1 <= size; at += kBlock) {
    const auto load = [&]<int kAt> IRS_FORCE_INLINE {
      return simd::Load<simd::U8x16>(data + at + kAt);
    };
    if (!f(SplitBlock<kCount>{load, kBlockBits})) {
      return at + kBlock;
    }
  }
  for (; at < size; at += kBlock) {
    const auto block = LoadBlock(data, size, at);
    const auto next = LoadBlock(data, size, at + kBlock);
    const auto load = [&]<int kAt> IRS_FORCE_INLINE {
      return ShiftBlocks<kAt>(block, block, next);
    };
    if (!f(SplitBlock<kCount>{load, (1U << std::min(kBlock, size - at)) - 1})) {
      return std::min(at + kBlock, size);
    }
  }
  return size;
}

struct PlanesAxis : Axis<size_t{1}, size_t{2}, size_t{3}, size_t{4}> {
  static constexpr size_t Of(uint8_t most) noexcept {
    return size_t{1} + (most >= 0xC0) + (most >= 0xE0) + (most >= 0xF0);
  }
};

class CharacterPairs {
 public:
  IRS_FORCE_INLINE bool Trusts(std::string_view a, bool constant) noexcept {
    if (!_checked) {
      _largest = LargestByte(a);
      _trusted = IsClean(a, _largest);
      _checked = constant;
    }
    return _trusted;
  }

  IRS_NO_INLINE int64_t Count(std::string_view a, bool constant,
                              std::string_view b) noexcept {
    const bool converts_faster =
      !constant && a.size() > 32 * kBlock && HasSupplementary(a);
    if (converts_faster || !Trusts(a, constant)) {
      return CountDecoded(a, b);
    }
    return Resolve<PlanesAxis>(_largest, [&]<size_t kPlanes> {
      if (!_split) {
        _count = 0;
        _rest = AsBytes(a);
        Split<kPlanes>();
        _split = constant && _rest.empty();
      }
      return CountShifted<kPlanes>(AsBytes(b));
    });
  }

 private:
  static constexpr size_t kUnits = 12 * kWindowBytes;
  static constexpr size_t kStride = kUnits + 3 * kBlock;

  uint8_t* Plane(size_t plane) noexcept {
    return _bytes.data() + plane * kStride;
  }

  template<size_t kPlanes>
  void Split() noexcept {
    const size_t done = ForEachSplit<kPlanes>(
      _rest, [&](const SplitBlock<kPlanes>& block) IRS_FORCE_INLINE {
        const auto order =
          LookUpHalves(duckdb::SET_BIT_POSITIONS, block.starts);
        for (size_t plane = 0; plane < kPlanes; ++plane) {
          const auto halves =
            simd::Halves(simd::Lookup16(block.planes[plane], order));
          simd::Store(Plane(plane) + _count, halves[0]);
          simd::Store(Plane(plane) + _count + block.counts[0], halves[1]);
        }
        _count += block.Count();
        return _count + kBlock <= kUnits;
      });
    _rest = _rest.subspan(done);
  }

  template<size_t kPlanes>
  int64_t CountShifted(std::span<const uint8_t> b) noexcept {
    int64_t equal = 0;
    size_t passed = 0;
    size_t seen = 0;
    for (;;) {
      const bool complete = _rest.empty();
      const size_t done = ForEachSplit<kPlanes + 1>(
        b, [&](const SplitBlock<kPlanes + 1>& block) IRS_FORCE_INLINE {
          const auto ranks = LookUpHalves(kRanks, block.starts);
          auto same = block.planes[kPlanes] == uint8_t{0};
          for (size_t plane = 0; plane < kPlanes; ++plane) {
            const uint8_t* const expected = Plane(plane) + seen;
            same &=
              block.planes[plane] ==
              simd::Lookup16(
                simd::Join(simd::Load<simd::U8x8>(expected),
                           simd::Load<simd::U8x8>(expected + block.counts[0])),
                ranks);
          }
          equal += std::popcount(simd::MoveMask(same) & block.starts);
          seen += block.Count();
          return complete ? seen <= _count : seen + kBlock <= _count;
        });
      b = b.subspan(done);
      if (complete || b.empty()) {
        break;
      }
      passed += seen;
      _count -= seen;
      for (size_t plane = 0; plane < kPlanes; ++plane) {
        std::memmove(Plane(plane), Plane(plane) + seen, _count);
      }
      seen = 0;
      Split<kPlanes>();
    }
    const std::string_view rest{reinterpret_cast<const char*>(_rest.data()),
                                _rest.size()};
    return seen == _count && CountUnits(TextUnit::Character, rest) == 0
             ? static_cast<int64_t>(passed + seen) - equal
             : kImpossible;
  }

  IRS_NO_INLINE int64_t CountDecoded(std::string_view a,
                                     std::string_view b) noexcept {
    constexpr size_t kMostBytes = 4 * kWindowBytes;
    std::array<char32_t, kMostBytes + kDecodeMargin> a_memory;
    std::array<char32_t, kMostBytes + kDecodeMargin> b_memory;
    std::span<const char32_t> x;
    std::span<const char32_t> y;
    const auto refill = [](std::string_view& text,
                           std::span<const char32_t>& ready, auto& memory) {
      if (ready.empty() && !text.empty()) {
        ready = LoadUnits(TextUnit::Character,
                          TakeWindow(TextUnit::Character, text, kMostBytes),
                          memory.data(), UnitCodes<char32_t>{});
      }
    };
    int64_t different = 0;
    do {
      refill(a, x, a_memory);
      refill(b, y, b_memory);
      const size_t size = std::min(x.size(), y.size());
      uint32_t found = 0;
      for (size_t i = 0; i < size; ++i) {
        found += x[i] != y[i];
      }
      different += found;
      x = x.subspan(size);
      y = y.subspan(size);
    } while ((!x.empty() || !a.empty()) && (!y.empty() || !b.empty()));
    return x.empty() && a.empty() && y.empty() && b.empty() ? different
                                                            : kImpossible;
  }

  bool _checked = false;
  bool _trusted = false;
  bool _split = false;
  uint8_t _largest = 0;
  size_t _count = 0;
  std::span<const uint8_t> _rest;
  std::array<uint8_t, kMostPlanes * kStride> _bytes;
};

template<TextUnit kUnit, bool kScattered>
IRS_FORCE_INLINE void CompareRows(const DistanceBatch& batch, int64_t* out) {
  constexpr bool kLower = kUnit == TextUnit::ByteToLower;
  constexpr bool kBytes = kUnit != TextUnit::Character;
  const DistanceBatch ordered = ConstantFirst(batch);
  CharacterPairs characters;
  InterruptBudget budget{ordered.context};
  for (size_t i = 0; i < ordered.count; ++i) {
    if constexpr (kScattered) {
      ordered.PrefetchAhead(i);
    }
    const uint32_t at = ordered.RowAt(i);
    const auto& x = ordered.a[at];
    const auto& y = ordered.b[at];
    int64_t different = kMisaligned;
    if (x.GetSize() == y.GetSize() && x.IsInlined()) {
      const auto x_bytes = std::bit_cast<simd::U8x16>(x);
      const auto y_bytes = std::bit_cast<simd::U8x16>(y);
      if (kBytes || !simd::AnyHighBit(x_bytes | y_bytes)) {
        out[at] =
          std::popcount(simd::MoveMask((kLower ? ToLower(x_bytes) : x_bytes) !=
                                       (kLower ? ToLower(y_bytes) : y_bytes)));
        continue;
      }
      const auto masks = ByteMasks::Of(x_bytes, y_bytes);
      if (masks.a == masks.b) {
        CharacterCount count;
        count.Add(masks.different, masks.a);
        different = count.different;
      }
    } else {
      budget.Spend(x.GetSize() / kWordChunks);
      const uint8_t* x_data = AsBytes(x.AsView()).data();
      const uint8_t* y_data = AsBytes(y.AsView()).data();
      if (x.GetSize() != y.GetSize()) {
        if (kBytes) {
          out[at] = kImpossible;
          continue;
        }
      } else {
        if (kBytes || *x_data < kNonAscii) {
          const auto [bytes, wide] =
            Compare<uint8_t, kLower>(x_data, y_data, x.GetSize());
          if (kBytes || !wide) {
            out[at] = bytes;
            continue;
          }
        }
        different = CompareAligned(x_data, y_data, x.GetSize());
      }
    }
    if constexpr (!kBytes) {
      const bool constant = ordered.a.constant;
      out[at] = different == 0 || (different != kMisaligned &&
                                   characters.Trusts(x.AsView(), constant))
                  ? different
                  : characters.Count(x.AsView(), constant, y.AsView());
    }
  }
}

}  // namespace

int64_t HammingDistance(TextUnit unit, std::string_view a, std::string_view b) {
  const duckdb::string_t x{a};
  const duckdb::string_t y{b};
  int64_t distance;
  HammingDistances({.unit = unit,
                    .a = {.data = &x, .sel = nullptr, .constant = false},
                    .b = {.data = &y, .sel = nullptr, .constant = false},
                    .rows = nullptr,
                    .count = 1,
                    .context = nullptr},
                   &distance);
  return distance;
}

void HammingDistances(const DistanceBatch& batch, int64_t* out) {
  Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
    Resolve(batch.unit, [&]<TextUnit kUnit> {
      Resolve(batch.IsScattered(), [&]<bool kScattered> {
        Compiled<kIsa, CompareRows<kUnit, kScattered>>::Run(batch, out);
      });
    });
  });
}

}  // namespace irs::string_distance
