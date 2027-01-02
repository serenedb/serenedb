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
#include "iresearch/utils/encoding/plain_search.hpp"

#include <algorithm>
#include <bit>
#include <cstring>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::encoding {
namespace {

using simd::U8x32;

inline constexpr size_t kBlock = 64;
inline constexpr size_t kSampled = 2048;
inline constexpr size_t kFew = 16;

template<typename Places>
uint64_t FilterPlain(const char* texts, size_t blocks, const Places& places,
                     uint64_t* hits) noexcept {
  const auto block_of = [&](const char* at) IRS_FORCE_INLINE {
    U8x32 same = ~U8x32{};
    for (const auto& place : places) {
      same &= std::bit_cast<U8x32>(simd::Load<U8x32>(at + place.at) ==
                                   static_cast<uint8_t>(place.byte));
    }
    return uint64_t{simd::MoveMask(same != 0)};
  };
  uint64_t any = 0;
  for (size_t block = 0; block != blocks; ++block) {
    const auto* const at = texts + block * kBlock;
    hits[block] = block_of(at) | block_of(at + kBlock / 2) << kBlock / 2;
    any |= hits[block];
  }
  return any;
}

#if defined(__x86_64__)
template<typename Places>
IRS_TARGET_AVX512 uint64_t FilterWide(const char* texts, size_t blocks,
                                      const Places& places,
                                      uint64_t* hits) noexcept {
  const auto first = _mm512_set1_epi8(places[0].byte);
  const auto second = _mm512_set1_epi8(places[1].byte);
  const auto third = _mm512_set1_epi8(places[2].byte);
  const size_t first_at = places[0].at;
  const size_t second_at = places[1].at;
  const size_t third_at = places[2].at;
  uint64_t any = 0;
  for (size_t block = 0; block != blocks; ++block) {
    const auto* const at = texts + block * kBlock;
    auto same =
      _mm512_cmpeq_epi8_mask(_mm512_loadu_si512(at + first_at), first);
    same = _mm512_mask_cmpeq_epi8_mask(same, _mm512_loadu_si512(at + second_at),
                                       second);
    same = _mm512_mask_cmpeq_epi8_mask(same, _mm512_loadu_si512(at + third_at),
                                       third);
    hits[block] = same;
    any |= same;
  }
  return any;
}
#endif

template<typename Places>
uint64_t Filter(const char* texts, size_t blocks, const Places& places,
                uint64_t* hits) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return FilterWide(texts, blocks, places, hits);
  }
#endif
  return FilterPlain(texts, blocks, places, hits);
}

}  // namespace

PlainSearch::PlainSearch(std::string_view needle, bool prefix)
  : _text{needle}, _prefix{prefix} {
  SDB_ASSERT(!needle.empty());
  std::copy_n(needle.data(), std::min(needle.size(), kReach), _first.data());
}

void PlainSearch::Choose(const char* texts, size_t bytes) noexcept {
  std::array<uint32_t, 256> seen{};
  for (size_t i = 0; i != std::min(bytes, kSampled); ++i) {
    ++seen[static_cast<uint8_t>(texts[i])];
  }
  const size_t size = std::min(_text.size(), kBlock);
  uint64_t taken = 0;
  for (auto& place : _places) {
    size_t best = 0;
    size_t least = ~size_t{0};
    for (size_t at = 0; at != size; ++at) {
      const size_t count = seen[static_cast<uint8_t>(_text[at])];
      if ((taken >> at & 1) == 0 && count < least) {
        least = count;
        best = at;
      }
    }
    place = {static_cast<uint8_t>(best), _text[best]};
    taken |= uint64_t{1} << best;
    seen[static_cast<uint8_t>(_text[best])] += kSampled;
  }
  _chosen = true;
}

bool PlainSearch::Scan(const char* texts, size_t bytes) {
  if (!_chosen) {
    Choose(texts, bytes);
  }
  constexpr size_t kLoaded = 2 * kBlock;
  const size_t words = (bytes + kBlock - 1) / kBlock;
  auto* const hits = RoomFor(_hits, words + 1);
  const size_t whole = bytes < kLoaded ? 0 : (bytes - kLoaded) / kBlock + 1;
  uint64_t any = Filter(texts, whole, _places, hits);
  const size_t done = whole * kBlock;
  std::array<char, 2 * kLoaded> rest{};
  std::copy_n(texts + done, bytes - done, rest.data());
  any |= Filter(rest.data(), words - whole, _places, hits + whole);
  if (any == 0) {
    return false;
  }
  hits[words] = 0;
  _found = 0;
  const bool sure = _text.size() <= _places.size();
  for (size_t word = 0; word != words; ++word) {
    if (!sure && hits[word] != 0) {
      uint64_t kept = 0;
      ForEachSetBit(hits[word], [&](uint32_t bit) {
        const size_t at = word * kBlock + bit;
        kept |= uint64_t{at + _text.size() <= bytes && IsAt(texts + at)} << bit;
      });
      hits[word] = kept;
    }
    _found += static_cast<size_t>(std::popcount(hits[word]));
  }
  return _found != 0;
}

IRS_FORCE_INLINE bool PlainSearch::IsAt(const char* text) const noexcept {
  const uint32_t differ =
    simd::MoveMask(simd::Load<U8x32>(text) != simd::Load<U8x32>(_first.data()));
  const size_t size = _text.size();
  return (differ & LowBits(std::min(size, kReach))) == 0 &&
         (size <= kReach || std::memcmp(text + kReach, _text.data() + kReach,
                                        size - kReach) == 0);
}

PlainSearch::Mask PlainSearch::Holding(std::span<const uint32_t> ends) {
  Mask found{};
  const size_t size = _text.size();
  const auto* const hits = _hits.data();
  const size_t words = (ends.back() + kBlock - 1) / kBlock;
  if (_found <= kFew) {
    const auto of_texts = ends.subspan(1);
    for (size_t word = 0; word != words; ++word) {
      ForEachSetBit(hits[word], [&](uint32_t bit) {
        const size_t at = word * kBlock + bit;
        const auto text = static_cast<size_t>(
          std::upper_bound(of_texts.begin(), of_texts.end(), at) -
          of_texts.begin());
        found[text / 64] |= uint64_t{at + size <= of_texts[text]} << text % 64;
      });
    }
    return found;
  }
  auto* const before = RoomFor(_before, words + 1);
  uint32_t sum = 0;
  for (size_t word = 0; word != words; ++word) {
    before[word] = sum;
    sum += static_cast<uint32_t>(std::popcount(hits[word]));
  }
  before[words] = sum;
  const auto before_at = [&](uint32_t at) IRS_FORCE_INLINE {
    return before[at / kBlock] + static_cast<uint32_t>(std::popcount(
                                   hits[at / kBlock] & LowBits(at % kBlock)));
  };
  const auto within = static_cast<uint32_t>(size - 1);
  for (size_t text = 0; text + 1 != ends.size(); ++text) {
    const uint32_t begin = ends[text];
    const uint32_t end = ends[text + 1];
    const uint32_t last = std::max(begin, end - std::min(end, within));
    found[text / 64] |= uint64_t{before_at(begin) != before_at(last)}
                        << text % 64;
  }
  return found;
}

PlainSearch::Mask PlainSearch::Starting(
  const char* texts, std::span<const uint32_t> ends) const noexcept {
  Mask found{};
  const size_t size = _text.size();
  for (size_t text = 0; text + 1 != ends.size(); ++text) {
    const bool starts =
      ends[text + 1] - ends[text] >= size && IsAt(texts + ends[text]);
    found[text / 64] |= uint64_t{starts} << text % 64;
  }
  return found;
}

}  // namespace irs::encoding
