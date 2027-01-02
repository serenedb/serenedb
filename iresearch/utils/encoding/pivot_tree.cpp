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

#include "iresearch/utils/encoding/pivot_tree.hpp"

#include <algorithm>
#include <bit>
#include <cstring>
#include <numeric>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/packed_block.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::encoding {
namespace {

constexpr auto kKeptFirst = [] {
  std::array<std::array<uint8_t, 8>, 256> kept{};
  for (size_t mask = 0; mask != kept.size(); ++mask) {
    size_t size = 0;
    for (uint8_t bit = 0; bit != 8; ++bit) {
      if ((mask >> bit & 1) != 0) {
        kept[mask][size++] = bit;
      }
    }
  }
  return kept;
}();

IRS_FORCE_INLINE uint8_t* KeepBytes(const simd::U8x32& from, uint32_t mask,
                                    uint8_t* to) noexcept {
  const auto words = std::bit_cast<std::array<uint64_t, 4>>(from);
  for (const uint64_t word : words) {
    const auto keep = static_cast<uint8_t>(mask);
    uint64_t places;
    std::memcpy(&places, kKeptFirst[keep].data(), sizeof(places));
    const auto kept = std::bit_cast<std::array<uint64_t, 2>>(simd::Lookup16(
      std::bit_cast<simd::U8x16>(std::array<uint64_t, 2>{word, 0}),
      std::bit_cast<simd::U8x16>(std::array<uint64_t, 2>{places, 0})));
    std::memcpy(to, kept.data(), sizeof(uint64_t));
    to += std::popcount(keep);
    mask >>= 8;
  }
  return to;
}

IRS_FORCE_INLINE inline uint64_t BitsAt(const byte_type* in,
                                        size_t bit) noexcept {
  const auto* at = in + bit / 8;
  const unsigned shift = bit % 8;
  return ReadAs<uint64_t>(at) >> shift | uint64_t{at[8]} << 1 << (63 - shift);
}

class OnesBefore {
 public:
  explicit OnesBefore(const byte_type* from) noexcept : _from{from} {
    _before[0] = 0;
  }

  IRS_FORCE_INLINE size_t operator[](size_t bit) noexcept {
    const size_t word = bit / 64;
    while (_known < word) {
#pragma clang loop vectorize(disable) unroll(full)
      for (size_t i = 0; i != kTogether; ++i, ++_known) {
        _before[_known + 1] = static_cast<uint16_t>(
          _before[_known] + static_cast<size_t>(std::popcount(Word(_known))));
      }
    }
    return _before[word] + static_cast<size_t>(std::popcount(
                             Word(word) & ((uint64_t{1} << bit % 64) - 1)));
  }

 private:
  static constexpr size_t kTogether = 4;
  static constexpr size_t kMost =
    kDeepestSymbol * bitpack::kBlockValues / 64 + 2 * kTogether;

  IRS_FORCE_INLINE uint64_t Word(size_t word) const noexcept {
    return ReadAs<uint64_t>(_from + word * sizeof(uint64_t));
  }

  const byte_type* _from;
  size_t _known = 0;
  std::array<uint16_t, kMost> _before;
};

inline constexpr size_t kRoom = 64;

class BitSteps {
 public:
  static constexpr size_t kBits = 56;

  BitSteps(const byte_type* in, size_t bit) noexcept
    : _at{in + bit / 8}, _shift{static_cast<unsigned>(bit % 8)} {}

  IRS_FORCE_INLINE uint64_t Next() noexcept {
    const uint64_t word = ReadAs<uint64_t>(_at) >> _shift;
    _at += kBits / 8;
    return word;
  }

 private:
  const byte_type* _at;
  unsigned _shift;
};

struct Split {
  uint8_t* left;
  uint8_t* right;
};

void SplitPart(std::span<const uint8_t> part, const uint8_t* rights, bool keeps,
               BitSink& sink, Split& to) noexcept {
  constexpr size_t kTogether = sizeof(simd::U8x32);
  const auto right = simd::Load<simd::U8x16>(rights);
  for (size_t at = 0; at < part.size(); at += kTogether) {
    const size_t count = std::min(kTogether, part.size() - at);
    simd::U8x32 here{};
    if (count == kTogether) {
      here = simd::Load<simd::U8x32>(part.data() + at);
    } else {
      std::memcpy(&here, part.data() + at, count);
    }
    const uint32_t all = ~uint32_t{0} >> (kTogether - count);
    const uint32_t rightwards =
      simd::MoveMask(std::bit_cast<simd::I8x32>(simd::Lookup16(right, here)) <
                     0) &
      all;
    sink.Put(rightwards, static_cast<unsigned>(count));
    if (keeps) {
      to.left = KeepBytes(here, ~rightwards & all, to.left);
      to.right = KeepBytes(here, rightwards, to.right);
    }
  }
}

#if defined(__x86_64__)
IRS_TARGET_AVX512_VBMI2 void SplitPartWide(std::span<const uint8_t> part,
                                           const uint8_t* rights, bool keeps,
                                           BitSink& sink, Split& to) noexcept {
  constexpr size_t kTogether = 64;
  const auto right = _mm512_broadcast_i32x4(
    _mm_loadu_si128(reinterpret_cast<const __m128i*>(rights)));
  for (size_t at = 0; at < part.size(); at += kTogether) {
    const size_t count = std::min(kTogether, part.size() - at);
    const auto all = _bzhi_u64(~uint64_t{0}, static_cast<unsigned>(count));
    const auto here = _mm512_maskz_loadu_epi8(all, part.data() + at);
    const uint64_t rightwards =
      _mm512_movepi8_mask(_mm512_shuffle_epi8(right, here)) & all;
    sink.Put(rightwards, static_cast<unsigned>(count));
    if (keeps) {
      _mm512_storeu_si512(to.left,
                          _mm512_maskz_compress_epi8(~rightwards & all, here));
      _mm512_storeu_si512(to.right,
                          _mm512_maskz_compress_epi8(rightwards, here));
      const auto ones = static_cast<size_t>(std::popcount(rightwards));
      to.left += count - ones;
      to.right += ones;
    }
  }
}
#endif

struct Sides {
  const uint8_t* left;
  const uint8_t* right;
  size_t left_moves;
  size_t right_moves;
};

inline constexpr auto kMerges = [] {
  std::array<uint64_t, 256> merges{};
  for (size_t mask = 0; mask != merges.size(); ++mask) {
    uint64_t left = 0;
    uint64_t right = 8;
    for (unsigned i = 0; i != 8; ++i) {
      const uint64_t from = (mask >> i & 1) != 0 ? right++ : left++;
      merges[mask] |= from << 8 * i;
    }
  }
  return merges;
}();

IRS_NO_INLINE void MergePlain(const byte_type* in, size_t bit, size_t count,
                              const Sides& from, uint8_t* out) noexcept {
  auto [left, right, left_moves, right_moves] = from;
  for (size_t i = 0; i < count; i += 32) {
    auto word = static_cast<uint32_t>(BitsAt(in, bit + i));
#pragma clang loop unroll(full)
    for (size_t step = 0; step != 4; ++step) {
      const size_t mask = word >> 8 * step & 0xFF;
      const auto ones = static_cast<size_t>(std::popcount(mask));
      const simd::U64x2 sides{ReadAs<uint64_t>(left), ReadAs<uint64_t>(right)};
      const simd::U64x2 index{kMerges[mask], 0};
      const auto merged = std::bit_cast<simd::U64x2>(simd::Lookup16(
        std::bit_cast<simd::U8x16>(sides), std::bit_cast<simd::U8x16>(index)));
      const uint64_t eight = merged[0];
      std::memcpy(out + i + 8 * step, &eight, sizeof(eight));
      left += (8 - ones) & left_moves;
      right += ones & right_moves;
    }
  }
}

void BlendPlain(const byte_type* in, size_t bit, size_t count, uint8_t left,
                uint8_t right, uint8_t* out) noexcept {
  const simd::U8x32 bits = std::bit_cast<simd::U8x32>(
    simd::U64x4{0x8040201008040201, 0x8040201008040201, 0x8040201008040201,
                0x8040201008040201});
  const simd::U8x32 spread = std::bit_cast<simd::U8x32>(
    simd::U64x4{0x0000000000000000, 0x0101010101010101, 0x0202020202020202,
                0x0303030303030303});
  const simd::U8x32 lefts = simd::U8x32{} + left;
  const simd::U8x32 rights = simd::U8x32{} + right;
  for (size_t i = 0; i < count; i += 32) {
    const auto word = static_cast<uint32_t>(BitsAt(in, bit + i));
    const auto four = std::bit_cast<simd::U8x16>(simd::U32x4{word, 0, 0, 0});
    const simd::U8x32 picked = simd::Lookup16(four, spread) & bits;
    simd::Store(out + i, picked == bits ? rights : lefts);
  }
}

#if defined(__x86_64__)
IRS_TARGET_AVX512_VBMI2 void MergeWide(const byte_type* in, size_t bit,
                                       size_t count, const Sides& from,
                                       uint8_t* out) noexcept {
  auto [left, right, left_moves, right_moves] = from;
  BitSteps steps{in, bit};
  for (size_t i = 0; i < count; i += BitSteps::kBits) {
    const uint64_t word = steps.Next();
    const auto ones =
      static_cast<size_t>(std::popcount(word << (64 - BitSteps::kBits)));
    const auto lefts = _mm512_maskz_expand_epi8(~word, simd::LoadApart(left));
    const auto merged =
      _mm512_mask_expand_epi8(lefts, word, simd::LoadApart(right));
    _mm512_storeu_si512(out + i, merged);
    left += (BitSteps::kBits - ones) & left_moves;
    right += ones & right_moves;
  }
}

IRS_TARGET_AVX512_VBMI2 void BlendWide(const byte_type* in, size_t bit,
                                       size_t count, uint8_t left,
                                       uint8_t right, uint8_t* out) noexcept {
  const auto lefts = _mm512_set1_epi8(static_cast<char>(left));
  const auto rights = _mm512_set1_epi8(static_cast<char>(right));
  BitSteps steps{in, bit};
  for (size_t i = 0; i < count; i += BitSteps::kBits) {
    _mm512_storeu_si512(out + i,
                        _mm512_mask_blend_epi8(steps.Next(), lefts, rights));
  }
}
#endif

inline constexpr auto kSame = [] {
  std::array<std::array<uint8_t, kRoom>, kMostSymbols> same{};
  for (size_t symbol = 0; symbol != same.size(); ++symbol) {
    same[symbol].fill(static_cast<uint8_t>(symbol));
  }
  return same;
}();

struct FoundNodes {
  const byte_type* in;
  std::span<const PivotNode> nodes;
  std::array<uint32_t, kMostSymbols> starts;
  std::array<uint16_t, kPivotLeaf + kMostSymbols> counts;
};

template<auto kMerge, auto kBlend>
IRS_FORCE_INLINE void FillNodes(const FoundNodes& found,
                                uint8_t* out) noexcept {
  alignas(64) uint8_t
    room[kDeepestSymbol * bitpack::kBlockValues + kMostSymbols * 2 * kRoom];
  std::array<const uint8_t*, kMostSymbols> made;
  uint8_t* to = room;
  for (size_t i = found.nodes.size(); i-- != 0;) {
    const auto [left, right] = found.nodes[i].child;
    const size_t count = found.counts[i];
    auto* const target = i == 0 ? out : to;
    if (left >= kPivotLeaf && right >= kPivotLeaf) {
      kBlend(found.in, found.starts[i], count, left - kPivotLeaf,
             right - kPivotLeaf, target);
    } else {
      const auto from = [&](uint8_t child) {
        return child >= kPivotLeaf ? kSame[child - kPivotLeaf].data()
                                   : made[child];
      };
      kMerge(found.in, found.starts[i], count,
             {.left = from(left),
              .right = from(right),
              .left_moves = left >= kPivotLeaf ? 0 : ~size_t{0},
              .right_moves = right >= kPivotLeaf ? 0 : ~size_t{0}},
             target);
    }
    made[i] = target;
    to += count + kRoom;
  }
}

void FillPlain(const FoundNodes& found, uint8_t* out) noexcept {
  FillNodes<MergePlain, BlendPlain>(found, out);
}

#if defined(__x86_64__)
IRS_TARGET_AVX512_VBMI2 void FillWide(const FoundNodes& found,
                                      uint8_t* out) noexcept {
  FillNodes<MergeWide, BlendWide>(found, out);
}
#endif

}  // namespace

SymbolDepths DepthsFor(std::span<const uint64_t> counts) noexcept {
  SDB_ASSERT(counts.size() <= kMostSymbols);
  SymbolDepths depths{};
  std::array<uint64_t, 2 * kMostSymbols> weight{};
  std::array<uint8_t, 2 * kMostSymbols> parent{};
  std::array<bool, 2 * kMostSymbols> open{};
  size_t nodes = counts.size();
  size_t left = 0;
  const uint64_t total =
    std::accumulate(counts.begin(), counts.end(), uint64_t{0});
  for (size_t i = 0; i != counts.size(); ++i) {
    weight[i] = std::max(counts[i], total >> (kDeepestSymbol - 1));
    open[i] = counts[i] != 0;
    left += open[i] ? 1 : 0;
  }
  const auto take = [&] {
    size_t least = nodes;
    for (size_t i = 0; i != nodes; ++i) {
      if (open[i] && (least == nodes || weight[i] < weight[least])) {
        least = i;
      }
    }
    open[least] = false;
    return least;
  };
  for (; left > 1; --left) {
    const size_t a = take();
    const size_t b = take();
    weight[nodes] = weight[a] + weight[b];
    parent[a] = parent[b] = static_cast<uint8_t>(nodes);
    open[nodes] = true;
    ++nodes;
  }
  std::array<uint8_t, 2 * kMostSymbols> depth{};
  for (size_t i = nodes; i-- != 0;) {
    if (parent[i] != 0) {
      depth[i] = static_cast<uint8_t>(depth[parent[i]] + 1);
    }
  }
  std::copy_n(depth.begin(), counts.size(), depths.begin());
  return depths;
}

void PivotTree::Build(const SymbolDepths& depths, size_t symbols) noexcept {
  _depths = depths;
  _symbols = symbols;
  std::array<uint8_t, kMostSymbols> order;
  size_t used = 0;
  for (size_t symbol = 0; symbol != symbols; ++symbol) {
    if (depths[symbol] != 0) {
      order[used++] = static_cast<uint8_t>(symbol);
    }
  }
  std::stable_sort(order.begin(), order.begin() + used,
                   [&](uint8_t a, uint8_t b) { return depths[a] < depths[b]; });
  _size = 0;
  if (used == 0) {
    return;
  }
  size_t level_begin = 0;
  size_t level_end = 1;
  _size = 1;
  size_t next = 0;
  for (uint8_t depth = 1; next != used; ++depth) {
    size_t slots = 2 * (level_end - level_begin);
    size_t slot = 0;
    const auto put = [&](uint8_t child) {
      _nodes[level_begin + slot / 2].child[slot % 2] = child;
      ++slot;
      --slots;
    };
    while (next != used && depths[order[next]] == depth) {
      put(static_cast<uint8_t>(order[next++] | kPivotLeaf));
    }
    level_begin = level_end;
    while (slots != 0) {
      const size_t at = slot;
      _nodes[level_begin - (at + slots) / 2 + at / 2].child[at % 2] =
        static_cast<uint8_t>(_size);
      ++slot;
      --slots;
      ++_size;
    }
    level_end = _size;
  }
}

void PivotTree::Open(PartCursor& in, size_t symbols) {
  constexpr unsigned kDeepest = 15;
  const auto* const packed = in.Take((symbols + 1) / 2);
  SymbolDepths depths{};
  size_t leaves = 0;
  for (size_t symbol = 0; symbol != symbols; ++symbol) {
    const auto depth =
      static_cast<uint8_t>(packed[symbol / 2] >> symbol % 2 * 4 & 0xF);
    CheckPart(depth <= kDeepestSymbol);
    depths[symbol] = depth;
    leaves += depth == 0 ? 0 : size_t{1} << (kDeepest - depth);
  }
  CheckPart(leaves == 0 || leaves == size_t{1} << kDeepest);
  Build(depths, symbols);
}

void PivotTree::Write(Buffer& out) const {
  auto* to = Grow(out, (_symbols + 1) / 2);
  std::fill_n(to, (_symbols + 1) / 2, byte_type{0});
  for (size_t symbol = 0; symbol != _symbols; ++symbol) {
    to[symbol / 2] |= static_cast<byte_type>(_depths[symbol] << symbol % 2 * 4);
  }
}

size_t PivotTree::Unpack(const byte_type* in, size_t bit, size_t count,
                         uint8_t* out) const noexcept {
  if (_size == 0) {
    std::fill_n(out, count, 0);
    return bit;
  }
  FoundNodes found;
  found.in = in + bit / 8;
  found.nodes = {_nodes.data(), _size};
  found.counts[0] = static_cast<uint16_t>(count);
  OnesBefore ones{found.in};
  size_t at = bit % 8;
  size_t before = ones[at];
  for (size_t i = 0; i != _size; ++i) {
    const size_t size = found.counts[i];
    found.starts[i] = static_cast<uint32_t>(at);
    at += size;
    const size_t until = ones[at];
    const size_t rights = until - before;
    before = until;
    const auto [left, right] = _nodes[i].child;
    found.counts[left] = static_cast<uint16_t>(size - rights);
    found.counts[right] = static_cast<uint16_t>(rights);
  }
#if defined(__x86_64__)
  if (HasAvx512Vbmi2()) {
    FillWide(found, out);
    return bit / 8 * 8 + at;
  }
#endif
  FillPlain(found, out);
  return bit / 8 * 8 + at;
}

PivotSides PivotTree::Sides() const noexcept {
  PivotSides sides{};
  std::array<uint16_t, kMostSymbols> held{};
  for (size_t i = _size; i-- != 0;) {
    const auto holds = [&](uint8_t child) {
      return child >= kPivotLeaf
               ? static_cast<uint16_t>(1U << (child - kPivotLeaf))
               : held[child];
    };
    const auto [left, right] = _nodes[i].child;
    const uint16_t rights = holds(right);
    held[i] = holds(left) | rights;
    for (size_t symbol = 0; symbol != kMostSymbols; ++symbol) {
      sides[i][symbol] = (rights >> symbol & 1) != 0 ? 0xFF : 0;
    }
  }
  return sides;
}

size_t PivotTree::Pack(const PivotSides& sides,
                       std::span<const uint8_t> symbols, byte_type* out,
                       size_t bit) const noexcept {
#if defined(__x86_64__)
  const auto split = HasAvx512Vbmi2() ? &SplitPartWide : &SplitPart;
#else
  const auto split = &SplitPart;
#endif
  constexpr size_t kLevel = bitpack::kBlockValues + kMostSymbols * kRoom;
  SDB_ASSERT(symbols.size() <= bitpack::kBlockValues);
  alignas(64) uint8_t room[2][kLevel];
  std::array<std::span<const uint8_t>, kMostSymbols> parts;
  parts[0] = symbols;
  uint8_t* next = room[0];
  size_t level = 0;
  size_t level_end = 1;
  BitSink sink{out, bit};
  for (size_t i = 0; i != _size; ++i) {
    if (i == level_end) {
      ++level;
      next = room[level % 2];
      level_end = LevelEnd(i);
    }
    const auto part = parts[i];
    const auto [left_child, right_child] = _nodes[i].child;
    uint8_t* const lefts = next;
    alignas(64) uint8_t rights[kLevel];
    Split to{lefts, rights};
    split(part, sides[i].data(),
          left_child < kPivotLeaf || right_child < kPivotLeaf, sink, to);
    if (left_child < kPivotLeaf) {
      parts[left_child] = {lefts, static_cast<size_t>(to.left - lefts)};
      next = to.left;
    }
    if (right_child < kPivotLeaf) {
      const auto right_size = static_cast<size_t>(to.right - rights);
      std::memcpy(next, rights, right_size);
      parts[right_child] = {next, right_size};
      next += right_size;
    }
    bit += part.size();
  }
  return bit;
}

size_t PivotTree::LevelEnd(size_t node) const noexcept {
  for (size_t i = node; i-- != 0;) {
    const auto [left, right] = _nodes[i].child;
    const size_t end = std::max(left < kPivotLeaf ? left + 1U : 0U,
                                right < kPivotLeaf ? right + 1U : 0U);
    if (end > node) {
      return end;
    }
  }
  return node;
}

}  // namespace irs::encoding
