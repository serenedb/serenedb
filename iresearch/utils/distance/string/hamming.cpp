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

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/distance/string/edit_kernels.hpp"
#include "iresearch/utils/distance/string/lanes.hpp"
#include "iresearch/utils/distance/string/scratch.hpp"
#include "iresearch/utils/distance/string/units.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

#pragma clang diagnostic ignored "-Wpsabi"

namespace irs::string_distance {
namespace {

constexpr int64_t kMisaligned = -1;

struct Comparison {
  int64_t different = kMisaligned;
  bool wide = true;
};

template<bool kLower, typename Block>
IRS_FORCE_INLINE uint64_t FindDifferences(const uint8_t* a, const uint8_t* b,
                                          Block& seen) noexcept {
  const auto unit = [](const Block& bytes) IRS_FORCE_INLINE {
    if constexpr (!kLower) {
      return bytes;
    } else if constexpr (sizeof(Block) == sizeof(Bytes)) {
      return LowerLanes(bytes);
    } else {
      return ToLower(bytes);
    }
  };
  const auto x = simd::Load<Block>(a);
  const auto y = simd::Load<Block>(b);
  seen |= x | y;
  return simd::MoveMask(unit(x) != unit(y));
}

template<typename F>
IRS_FORCE_INLINE auto WithBothEnds(size_t size, F&& f) noexcept {
  SDB_ASSERT(kBlock <= size && size <= kWordBits);
  if (size < sizeof(simd::U8x32)) {
    return f.template operator()<simd::U8x16>(size - sizeof(simd::U8x16));
  }
  return f.template operator()<simd::U8x32>(size - sizeof(simd::U8x32));
}

template<bool kLower>
IRS_FORCE_INLINE Comparison CompareWord(const uint8_t* a, const uint8_t* b,
                                        size_t size) noexcept {
  return WithBothEnds(size, [&]<typename Block>(size_t last) IRS_FORCE_INLINE {
    Block seen{};
    const uint64_t different = FindDifferences<kLower>(a, b, seen) |
                               FindDifferences<kLower>(a + last, b + last, seen)
                                 << last;
    return Comparison{.different = std::popcount(different),
                      .wide = simd::AnyHighBit(seen)};
  });
}

template<bool kLower>
IRS_FORCE_INLINE Comparison CompareWords(const uint8_t* a, const uint8_t* b,
                                         size_t size) noexcept {
  SDB_ASSERT(size > kWordBits);
  Bytes seen{};
  int64_t different = 0;
  size_t at = 0;
  for (; at + kWordBits < size; at += kWordBits) {
    different += std::popcount(FindDifferences<kLower>(a + at, b + at, seen));
  }
  const size_t last = size - kWordBits;
  different += std::popcount(
    FindDifferences<kLower>(a + last, b + last, seen) >> (at - last));
  return {.different = different, .wide = simd::AnyHighBit(seen)};
}

struct ByteMasks {
  uint64_t different;
  uint64_t a;
  uint64_t b;

  template<typename Block>
  IRS_FORCE_INLINE static ByteMasks Of(const Block& a,
                                       const Block& b) noexcept {
    using Signed = simd::Vec<int8_t, sizeof(Block)>;
    constexpr auto kLeast = static_cast<int8_t>(0xC0);
    return {.different = simd::MoveMask(a != b),
            .a = simd::MoveMask(std::bit_cast<Signed>(a) < kLeast),
            .b = simd::MoveMask(std::bit_cast<Signed>(b) < kLeast)};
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

IRS_FORCE_INLINE int64_t CompareAligned(const uint8_t* a, const uint8_t* b,
                                        size_t size) noexcept {
  CharacterCount count;
  if (size <= kWordBits) {
    return WithBothEnds(
      size, [&]<typename Block>(size_t last) IRS_FORCE_INLINE {
        const auto start =
          ByteMasks::Of(simd::Load<Block>(a), simd::Load<Block>(b));
        const auto end = ByteMasks::Of(simd::Load<Block>(a + last),
                                       simd::Load<Block>(b + last));
        count.Add(start.different | end.different << last,
                  start.a | end.a << last);
        return start.a == start.b && end.a == end.b ? count.Finish()
                                                    : kMisaligned;
      });
  }
  const auto masks_at = [&](size_t at) IRS_FORCE_INLINE {
    return ByteMasks::Of(simd::Load<Bytes>(a + at), simd::Load<Bytes>(b + at));
  };
  size_t at = 0;
  for (; at + kWordBits < size; at += kWordBits) {
    const auto masks = masks_at(at);
    if (masks.a != masks.b) {
      return kMisaligned;
    }
    count.Add(masks.different, masks.a);
  }
  const size_t last = size - kWordBits;
  const auto masks = masks_at(last);
  if (masks.a != masks.b) {
    return kMisaligned;
  }
  count.Add(masks.different >> (at - last), masks.a >> (at - last));
  return count.Finish();
}

bool IsClean(std::string_view text, uint8_t largest) noexcept {
  constexpr std::string_view kReplacement = "\xEF\xBF\xBD";
  return simdutf::validate_utf8(text.data(), text.size()) &&
         (largest < static_cast<uint8_t>(kReplacement[0]) ||
          !text.contains(kReplacement));
}

constexpr size_t kMostPlanes = 4;

struct Planes {
  static constexpr size_t kUnits = 12 * kWindowBytes;
  static constexpr size_t kStride = kUnits + kWordBits;

  uint8_t* At(size_t plane, size_t unit) noexcept {
    return bytes.data() + plane * kStride + unit;
  }

  size_t count = 0;
  alignas(char32_t) std::array<uint8_t, kMostPlanes * kStride> bytes;
};

struct Compared {
  size_t bytes = 0;
  size_t units = 0;
  int64_t equal = 0;
};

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

struct Blocks {
  template<size_t kPlanes>
  static size_t Append(std::span<const uint8_t> text, Planes& planes) noexcept {
    return ForEachSplit<kPlanes>(
      text, [&](const SplitBlock<kPlanes>& block) IRS_FORCE_INLINE {
        const auto order =
          LookUpHalves(duckdb::SET_BIT_POSITIONS, block.starts);
        for (size_t plane = 0; plane < kPlanes; ++plane) {
          const auto halves =
            simd::Halves(simd::Lookup16(block.planes[plane], order));
          uint8_t* const to = planes.At(plane, planes.count);
          simd::Store(to, halves[0]);
          simd::Store(to + block.counts[0], halves[1]);
        }
        planes.count += block.Count();
        return planes.count + kBlock <= Planes::kUnits;
      });
  }

  template<size_t kPlanes>
  static Compared Compare(std::span<const uint8_t> text, Planes& planes,
                          bool complete) noexcept {
    Compared result;
    result.bytes = ForEachSplit<kPlanes + 1>(
      text, [&](const SplitBlock<kPlanes + 1>& block) IRS_FORCE_INLINE {
        const auto ranks = LookUpHalves(kRanks, block.starts);
        auto same = block.planes[kPlanes] == uint8_t{0};
        for (size_t plane = 0; plane < kPlanes; ++plane) {
          const uint8_t* const expected = planes.At(plane, result.units);
          same &=
            block.planes[plane] ==
            simd::Lookup16(
              simd::Join(simd::Load<simd::U8x8>(expected),
                         simd::Load<simd::U8x8>(expected + block.counts[0])),
              ranks);
        }
        result.equal += std::popcount(simd::MoveMask(same) & block.starts);
        result.units += block.Count();
        return complete ? result.units <= planes.count
                        : result.units + kBlock <= planes.count;
      });
    return result;
  }
};

#if defined(__x86_64__)
struct WideBlocks {
  template<size_t kPlanes>
  IRS_TARGET_AVX512_VBMI2 IRS_NO_INLINE static size_t Append(
    std::span<const uint8_t> text, Planes& planes) noexcept {
    return ForEach<kPlanes>(
      text, [&](const Split<kPlanes>& block)
              IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
                for (size_t plane = 0; plane < kPlanes; ++plane) {
                  _mm512_storeu_si512(planes.At(plane, planes.count),
                                      block.planes[plane]);
                }
                planes.count += block.count;
                return planes.count + kWordBits <= Planes::kUnits;
              });
  }

  template<size_t kPlanes>
  IRS_TARGET_AVX512_VBMI2 IRS_NO_INLINE static Compared Compare(
    std::span<const uint8_t> text, Planes& planes, bool complete) noexcept {
    const size_t most = planes.count - (complete ? 0 : kWordBits);
    Compared result;
    result.bytes = ForEach<kPlanes + 1>(
      text, [&](const Split<kPlanes + 1>& block)
              IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
                const __m512i& rest = block.planes[kPlanes];
                __mmask64 same = _mm512_testn_epi8_mask(rest, rest);
                for (size_t plane = 0; plane < kPlanes; ++plane) {
                  same = _mm512_mask_cmpeq_epi8_mask(
                    same, block.planes[plane],
                    _mm512_loadu_si512(planes.At(plane, result.units)));
                }
                result.equal += std::popcount(_bzhi_u64(same, block.count));
                result.units += block.count;
                return result.units <= most;
              });
    return result;
  }

 private:
  template<size_t kCount>
  struct Split {
    std::array<__m512i, kCount> planes;
    uint32_t count;
  };

  template<size_t kCount, typename F>
  IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE static size_t ForEach(
    std::span<const uint8_t> text, F&& f) noexcept {
    const __m512i least = _mm512_set1_epi8(static_cast<char>(0xC0));
    const uint8_t* const data = text.data();
    const size_t size = text.size();
    const auto split =
      [&](const auto& load) IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
        Split<kCount> block;
        const __m512i first = load(0);
        const __mmask64 starts = _mm512_cmpge_epi8_mask(first, least);
        block.planes[0] = _mm512_maskz_compress_epi8(starts, first);
        block.count = static_cast<uint32_t>(std::popcount(starts));
        __mmask64 belongs = _mm512_movepi8_mask(first);
        for (size_t plane = 1; plane < kCount; ++plane) {
          const __m512i bytes = load(plane);
          belongs = _mm512_mask_cmplt_epi8_mask(belongs, bytes, least);
          block.planes[plane] = _mm512_maskz_compress_epi8(
            starts, _mm512_maskz_mov_epi8(belongs, bytes));
        }
        return block;
      };
    size_t at = 0;
    for (; at + kWordBits + kCount - 1 <= size; at += kWordBits) {
      const auto load = [&](size_t plane)
                          IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
                            return _mm512_loadu_si512(data + at + plane);
                          };
      if (!f(split(load))) {
        return at + kWordBits;
      }
    }
    for (; at < size; at += kWordBits) {
      const auto load =
        [&](size_t plane) IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
          const size_t left = std::max(size, at + plane) - at - plane;
          const uint8_t outside = plane == 0 ? kNonAscii : 0;
          return _mm512_mask_loadu_epi8(
            _mm512_set1_epi8(static_cast<char>(outside)),
            _bzhi_u64(~uint64_t{0}, std::min(left, kWordBits)),
            data + at + plane);
        };
      if (!f(split(load))) {
        return std::min(at + kWordBits, size);
      }
    }
    return size;
  }
};
#else
using WideBlocks = Blocks;
#endif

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
    const bool converts_faster = a.size() > 32 * kBlock && !HasAvx512Vbmi2();
    if (converts_faster || !Trusts(a, constant)) {
      return Resolve(
        AsBytes(a)[0] >= 0xE0 || HasSupplementary(a), [&]<bool kWide> {
          using Unit = std::conditional_t<kWide, char32_t, char16_t>;
          return CountDecoded<Unit>(a, constant, b);
        });
    }
    return Resolve<PlanesAxis>(_largest, [&]<size_t kPlanes> {
      return HasAvx512Vbmi2()
               ? CountShifted<WideBlocks, kPlanes>(a, constant, AsBytes(b))
               : CountShifted<Blocks, kPlanes>(a, constant, AsBytes(b));
    });
  }

 private:
  template<typename B, size_t kPlanes>
  int64_t CountShifted(std::string_view a, bool constant,
                       std::span<const uint8_t> b) noexcept {
    if (!_split) {
      _planes.count = 0;
      _rest = AsBytes(a);
      _rest = _rest.subspan(B::template Append<kPlanes>(_rest, _planes));
      _split = constant && _rest.empty();
    }
    int64_t equal = 0;
    size_t passed = 0;
    for (;;) {
      const bool complete = _rest.empty();
      const Compared compared =
        B::template Compare<kPlanes>(b, _planes, complete);
      equal += compared.equal;
      passed += compared.units;
      b = b.subspan(compared.bytes);
      if (complete || b.empty()) {
        const std::string_view rest{reinterpret_cast<const char*>(_rest.data()),
                                    _rest.size()};
        return compared.units == _planes.count &&
                   CountUnits(TextUnit::Character, rest) == 0
                 ? static_cast<int64_t>(passed) - equal
                 : kImpossible;
      }
      _planes.count -= compared.units;
      for (size_t plane = 0; plane < kPlanes; ++plane) {
        std::memmove(_planes.At(plane, 0), _planes.At(plane, compared.units),
                     _planes.count);
      }
      _rest = _rest.subspan(B::template Append<kPlanes>(_rest, _planes));
    }
  }

  template<typename Unit>
  IRS_NO_INLINE int64_t CountDecoded(std::string_view a, bool constant,
                                     std::string_view b) noexcept {
    constexpr size_t kMostBytes = 4 * kWindowBytes;
    constexpr size_t kRoom = kMostBytes + kDecodeMargin;
    static_assert(kRoom <= Planes::kStride);
    using Count = WordOf<sizeof(Unit)>;
    static_assert(kRoom <= std::numeric_limits<Count>::max());
    auto* const a_memory = reinterpret_cast<Unit*>(_planes.bytes.data());
    std::array<Unit, kRoom> b_memory;
    SupplementaryCodes unknown;
    const auto load = [&](std::string_view text, Unit* memory) {
      if constexpr (sizeof(Unit) == sizeof(char16_t)) {
        return LoadUnits(TextUnit::Character, text, memory,
                         UnitCodes<Unit>{.codes = &unknown});
      } else {
        return LoadUnits(TextUnit::Character, text, memory, UnitCodes<Unit>{});
      }
    };
    const auto refill = [&](std::string_view& text,
                            std::span<const Unit>& ready, Unit* memory) {
      if (ready.empty() && !text.empty()) {
        ready = load(TakeWindow(TextUnit::Character, text, kMostBytes), memory);
      }
    };
    if (constant && _decoded == 0 &&
        CountUnits(TextUnit::Character, a) + kDecodeMargin <= Planes::kStride) {
      _decoded = load(a, a_memory).size();
    }
    std::span<const Unit> x{a_memory, _decoded};
    std::span<const Unit> y;
    if (_decoded != 0) {
      a = {};
    }
    int64_t different = 0;
    do {
      refill(a, x, a_memory);
      refill(b, y, b_memory.data());
      const size_t size = std::min(x.size(), y.size());
      Count found = 0;
      for (size_t i = 0; i < size; ++i) {
        found += static_cast<Count>(x[i] != y[i]);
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
  size_t _decoded = 0;
  std::span<const uint8_t> _rest;
  Planes _planes;
};

constexpr uint32_t kInlined = duckdb::string_t::INLINE_LENGTH;
constexpr size_t kHalf = kBlock / 2;

constexpr auto kInOrder = [] {
  std::array<std::array<uint8_t, kBlock>, kBlock - kInlined + 1> orders;
  for (size_t stored = kInlined; stored <= kBlock; ++stored) {
    for (size_t i = 0; i < kBlock; ++i) {
      orders[stored - kInlined][i] =
        static_cast<uint8_t>(i < kHalf    ? i + kHalf
                             : i < stored ? i + kHalf - stored
                                          : kNonAscii);
    }
  }
  return orders;
}();

IRS_FORCE_INLINE simd::U8x16 LoadEndFirst(const duckdb::string_t& text,
                                          size_t stored) noexcept {
  const char* const data = DataOf(text);
  return simd::Join(simd::Load<simd::U8x8>(data + stored - kHalf),
                    simd::Load<simd::U8x8>(data));
}

template<TextUnit kUnit>
IRS_FORCE_INLINE void CompareLong(const uint8_t* a, const uint8_t* b,
                                  size_t size, Comparison& result) noexcept {
  constexpr bool kBytes = kUnit != TextUnit::Character;
  if (size > kWordBits && (kBytes || *a < kNonAscii)) {
    result = CompareWords<kUnit == TextUnit::ByteToLower>(a, b, size);
    if (kBytes || !result.wide) {
      return;
    }
  }
  result = {.different = CompareAligned(a, b, size)};
}

template<Isa kIsa, TextUnit kUnit, bool kConstant, RowLayout kLayout>
IRS_FORCE_INLINE void CompareRows(const DistanceBatch& batch, int64_t* out) {
  constexpr bool kFlat = kLayout == RowLayout::Flat;
  constexpr bool kLower = kUnit == TextUnit::ByteToLower;
  constexpr bool kBytes = kUnit != TextUnit::Character;
  const StringArgument a = batch.a;
  const StringArgument b = batch.b;
  const size_t count = batch.count;
  const duckdb::string_t constant = kConstant ? a[0] : duckdb::string_t{};
  const uint32_t constant_size = constant.GetSize();
  const uint32_t constant_stored =
    std::clamp(constant_size, kInlined, uint32_t{kBlock});
  const auto constant_bytes = LoadEndFirst(constant, constant_stored);
  CharacterPairs characters;
  InterruptBudget budget{batch.context};
  for (size_t i = 0; i < count; ++i) {
    if constexpr (kLayout == RowLayout::Scattered) {
      batch.PrefetchAhead(i);
    }
    const size_t at = kFlat ? i : batch.RowAt(i);
    const auto& x = kConstant ? constant : a.At<kFlat>(at);
    const auto& y = b.At<kFlat>(at);
    const uint32_t size = kConstant ? constant_size : x.GetSize();
    int64_t different = kMisaligned;
    if (size != y.GetSize()) [[unlikely]] {
      if constexpr (kBytes) {
        out[at] = kImpossible;
        continue;
      } else {
        budget.Spend(std::max<uint32_t>(size, y.GetSize()) / kWordChunks);
      }
    } else if (size <= kBlock) {
      const uint32_t stored =
        kConstant ? constant_stored : std::max(size, kInlined);
      const auto x_bytes = kConstant ? constant_bytes : LoadEndFirst(x, stored);
      const auto y_bytes = LoadEndFirst(y, stored);
      if (kBytes || !simd::AnyHighBit(x_bytes | y_bytes)) [[likely]] {
        const uint32_t bytes =
          simd::MoveMask((kLower ? ToLower(x_bytes) : x_bytes) !=
                         (kLower ? ToLower(y_bytes) : y_bytes));
        out[at] = std::popcount(bytes & ((1U << stored) - 1));
        continue;
      }
      const auto order =
        simd::Load<simd::U8x16>(kInOrder[stored - kInlined].data());
      const auto masks = ByteMasks::Of(simd::Lookup16(x_bytes, order),
                                       simd::Lookup16(y_bytes, order));
      if (masks.a == masks.b) {
        CharacterCount changed;
        changed.Add(masks.different, masks.a);
        different = changed.different;
      }
    } else {
      budget.Spend(size / kWordChunks);
      const uint8_t* const x_data = AsBytes(x.AsView()).data();
      const uint8_t* const y_data = AsBytes(y.AsView()).data();
      if (size <= kWordBits && (kBytes || *x_data < kNonAscii)) [[likely]] {
        const auto result = CompareWord<kLower>(x_data, y_data, size);
        if (kBytes || !result.wide) [[likely]] {
          out[at] = result.different;
          continue;
        }
      }
      Comparison result;
      Compiled<kIsa, CompareLong<kUnit>>::Run(x_data, y_data, size, result);
      if (kBytes || !result.wide) {
        out[at] = result.different;
        continue;
      }
      different = result.different;
    }
    if constexpr (!kBytes) {
      out[at] = different == 0 || (different != kMisaligned &&
                                   characters.Trusts(x.AsView(), kConstant))
                  ? different
                  : characters.Count(x.AsView(), kConstant, y.AsView());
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
  const DistanceBatch ordered = ConstantFirst(batch);
  Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
    Resolve(ordered.unit, [&]<TextUnit kUnit> {
      Resolve(ordered.a.constant, [&]<bool kConstant> {
        Resolve(ordered.Layout(kConstant), [&]<RowLayout kLayout> {
          Compiled<kIsa, CompareRows<kIsa, kUnit, kConstant, kLayout>>::Run(
            ordered, out);
        });
      });
    });
  });
}

}  // namespace irs::string_distance
