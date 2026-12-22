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

#include "iresearch/utils/distance/jaro_winkler.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <simdutf.h>

#include <algorithm>
#include <array>
#include <bit>
#include <type_traits>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"

namespace irs {
namespace {

constexpr double kPrefixWeight = 0.1;
constexpr double kCutoffSlack = 1e-12;
constexpr int64_t kWordBits = 64;
constexpr size_t kAlphabet = 256;
constexpr size_t kInlineCodePoints = 256;
constexpr size_t kSimdDecodeBytes = 16;
constexpr char32_t kNoCodePoint = 0xFFFFFFFF;
constexpr uint32_t kNonAscii = 0x80;

struct LanesAxis : Axis<size_t{8}, size_t{16}, size_t{32}, size_t{64}> {
  static constexpr size_t Of(size_t size) noexcept {
    return std::bit_ceil(std::max(size, size_t{8}));
  }
};

int64_t Words(int64_t size) noexcept {
  return (size + kWordBits - 1) / kWordBits;
}

void SetMasks(std::string_view text, uint64_t* masks) noexcept {
  for (size_t i = 0; i < text.size(); ++i) {
    masks[(i / kWordBits) * kAlphabet + static_cast<uint8_t>(text[i])] |=
      uint64_t{1} << (i % kWordBits);
  }
}

struct ByteMasks {
  const uint64_t* table;

  IRS_FORCE_INLINE uint64_t operator()(int64_t word, char unit) const noexcept {
    return table[word * kAlphabet + static_cast<uint8_t>(unit)];
  }
};

template<size_t kLanes>
struct CodePointMasks {
  const char32_t* lanes;

  IRS_FORCE_INLINE uint64_t operator()(int64_t word,
                                       char32_t unit) const noexcept {
    return simd::MoveMask(
      simd::Load<simd::Vec<uint32_t, kLanes>>(lanes + word * kWordBits) ==
      static_cast<uint32_t>(unit));
  }
};

template<typename Unit>
size_t DecodePadded(std::string_view text, Unit* out, size_t padding) noexcept {
  size_t size = 0;
  if constexpr (std::is_same_v<Unit, char32_t>) {
    if (text.size() >= kSimdDecodeBytes) {
      size = simdutf::convert_utf8_to_utf32(text.data(), text.size(), out);
    }
    if (size == 0) {
      for (size_t position = 0; position < text.size();) {
        const char* s = text.data() + position;
        const auto lead = static_cast<uint8_t>(s[0]);
        size_t length = 1;
        while (length < text.size() - position &&
               utf8_utils::IsContinuation(static_cast<uint8_t>(s[length]))) {
          ++length;
        }
        if (lead < kNonAscii) {
          out[size++] = lead;
        } else if (!utf8_utils::IsContinuation(lead)) {
          uint32_t cp;
          out[size++] = utf8_utils::DecodeWellFormed(s, length, cp) == length
                          ? cp
                          : utf8_utils::kReplacementChar32;
        }
        position += length;
      }
    }
  } else {
    const auto* data = reinterpret_cast<const uint8_t*>(text.data());
    const size_t length = text.size();
    const auto keep = [&](simd::U8x16 block, uint32_t lanes) IRS_FORCE_INLINE {
      const auto continuation =
        simd::MoveMask((block & uint8_t{0xC0}) == uint8_t{0x80});
      size += CompressStore(
        reinterpret_cast<uint8_t*>(out + size),
        __builtin_elementwise_min(block, simd::U8x16{} + uint8_t{kNonAscii}),
        ~uint32_t{continuation} & lanes);
    };
    constexpr size_t kBlock = sizeof(simd::U8x16);
    constexpr size_t kHalf = kBlock / 2;
    if (length < kBlock) {
      const bool two = length > kHalf;
      const uint64_t low = length >= kHalf ? absl::little_endian::Load64(data)
                                           : LoadPartial64(data, length);
      const uint64_t high =
        two ? absl::little_endian::Load64(data + length - kHalf) : 0;
      keep(std::bit_cast<simd::U8x16>(simd::U64x2{low, high}),
           two ? (0xFFFF & ~((1U << (kBlock + kHalf - length)) - 1)) | 0xFF
               : (1U << length) - 1);
    } else {
      size_t position = 0;
      for (; position + kBlock <= length; position += kBlock) {
        keep(simd::Load<simd::U8x16>(data + position), 0xFFFF);
      }
      if (position < length) {
        keep(simd::Load<simd::U8x16>(data + length - kBlock),
             0xFFFF & ~((1U << (kBlock - (length - position))) - 1));
      }
    }
  }
  std::fill_n(out + size, padding, static_cast<Unit>(kNoCodePoint));
  return size;
}

template<typename Unit>
constexpr size_t kStoreSlack =
  std::is_same_v<Unit, char> ? sizeof(simd::U8x16) : 0;

template<typename Unit, size_t kPadding>
class Units {
 public:
  explicit Units(std::string_view text) {
    Unit* out = _inline.data();
    if (text.size() > kInlineCodePoints) {
      _heap.resize(text.size() + kExtra);
      out = _heap.data();
    }
    _view = {out, DecodePadded(text, out, kPadding)};
  }

  Units(const Units&) = delete;
  Units& operator=(const Units&) = delete;

  std::basic_string_view<Unit> View() const noexcept { return _view; }

 private:
  static constexpr size_t kExtra = kPadding + kStoreSlack<Unit>;

  std::array<Unit, kInlineCodePoints + kExtra> _inline;
  ScratchVector<Unit> _heap;
  std::basic_string_view<Unit> _view;
};

bool LengthFilter(int64_t p_len, int64_t t_len, double score_cutoff) noexcept {
  if (p_len == 0 || t_len == 0) {
    return false;
  }
  if (score_cutoff <= 0) {
    return true;
  }
  const auto min_len = static_cast<double>(std::min(p_len, t_len));
  double sim = min_len / static_cast<double>(p_len) +
               min_len / static_cast<double>(t_len) + 1.0;
  sim /= 3.0;
  return sim >= score_cutoff;
}

bool CommonFilter(int64_t p_len, int64_t t_len, int64_t common,
                  double score_cutoff) noexcept {
  if (common == 0) {
    return false;
  }
  if (score_cutoff <= 0) {
    return true;
  }
  double sim = 0;
  sim += static_cast<double>(common) / static_cast<double>(p_len);
  sim += static_cast<double>(common) / static_cast<double>(t_len);
  sim += 1.0;
  sim /= 3.0;
  return sim >= score_cutoff;
}

double Similarity(int64_t p_len, int64_t t_len, int64_t common,
                  int64_t transpositions) noexcept {
  transpositions /= 2;
  double sim = 0;
  sim += static_cast<double>(common) / static_cast<double>(p_len);
  sim += static_cast<double>(common) / static_cast<double>(t_len);
  sim += (static_cast<double>(common) - static_cast<double>(transpositions)) /
         static_cast<double>(common);
  return sim / 3.0;
}

double Cutoff(double sim, double score_cutoff) noexcept {
  return sim >= score_cutoff ? sim : 0;
}

template<typename Unit>
int64_t TrimToBound(std::basic_string_view<Unit>& p,
                    std::basic_string_view<Unit>& t) noexcept {
  const auto p_len = static_cast<int64_t>(p.size());
  const auto t_len = static_cast<int64_t>(t.size());
  if (t_len > p_len) {
    const int64_t bound = t_len / 2 - 1;
    if (t_len > p_len + bound) {
      t = t.substr(0, static_cast<size_t>(p_len + bound));
    }
    return bound;
  }
  const int64_t bound = p_len / 2 - 1;
  if (p_len > t_len + bound) {
    p = p.substr(0, static_cast<size_t>(t_len + bound));
  }
  return bound;
}

struct Matches {
  int64_t common;
  int64_t transpositions;
};

template<typename Unit, typename Masks>
Matches MatchWord(const Masks& masks, std::basic_string_view<Unit> p,
                  std::basic_string_view<Unit> t, int64_t bound, int64_t p_len,
                  int64_t t_len, double score_cutoff, int64_t prefix,
                  bool& rejected) noexcept {
  uint64_t p_flag = 0;
  uint64_t t_flag = 0;
  uint64_t window =
    bound + 1 >= kWordBits ? ~uint64_t{0} : (uint64_t{1} << (bound + 1)) - 1;
  const auto last = static_cast<int64_t>(t.size()) - 1;
  uint64_t candidates = masks(0, t[0]) & window;
  const auto take = [&](int64_t j) IRS_FORCE_INLINE {
    const uint64_t match = candidates & ~p_flag;
    p_flag |= match & (0 - match);
    t_flag |= static_cast<uint64_t>(match != 0) << j;
  };
  int64_t j = 0;
  for (const int64_t grow = std::min(bound, last); j < grow; ++j) {
    take(j);
    window = (window << 1) | 1;
    candidates = masks(0, t[j + 1]) & window;
  }
  for (; j < last; ++j) {
    take(j);
    window <<= 1;
    candidates = masks(0, t[j + 1]) & window;
  }
  take(last);
  const int64_t common = prefix + std::popcount(p_flag);
  if (!CommonFilter(p_len, t_len, common, score_cutoff)) {
    rejected = true;
    return {};
  }
  int64_t transpositions = 0;
  for (; t_flag != 0; t_flag &= t_flag - 1, p_flag &= p_flag - 1) {
    transpositions +=
      p[std::countr_zero(p_flag)] != t[std::countr_zero(t_flag)];
  }
  return {.common = common, .transpositions = transpositions};
}

template<typename Unit, typename Masks>
Matches MatchBlock(const Masks& masks, std::basic_string_view<Unit> p,
                   std::basic_string_view<Unit> t, int64_t bound, int64_t p_len,
                   int64_t t_len, double score_cutoff, int64_t prefix,
                   bool& rejected) {
  const auto p_size = static_cast<int64_t>(p.size());
  const auto t_size = static_cast<int64_t>(t.size());
  absl::InlinedVector<uint64_t, 8> p_flag(static_cast<size_t>(Words(p_size)));
  absl::InlinedVector<uint64_t, 8> t_flag(static_cast<size_t>(Words(t_size)));
  for (int64_t j = 0; j < t_size; ++j) {
    const int64_t lo = std::max<int64_t>(0, j - bound);
    const int64_t hi = std::min<int64_t>(p_size - 1, j + bound);
    for (int64_t w = lo / kWordBits; w <= hi / kWordBits; ++w) {
      uint64_t match = masks(w, t[j]) & ~p_flag[w];
      if (w == lo / kWordBits) {
        match &= ~uint64_t{0} << (lo % kWordBits);
      }
      if (w == hi / kWordBits) {
        match &= ~uint64_t{0} >> (kWordBits - 1 - hi % kWordBits);
      }
      if (match != 0) {
        p_flag[w] |= match & (0 - match);
        t_flag[j / kWordBits] |= uint64_t{1} << (j % kWordBits);
        break;
      }
    }
  }
  int64_t common = prefix;
  for (const uint64_t flags : p_flag) {
    common += std::popcount(flags);
  }
  if (!CommonFilter(p_len, t_len, common, score_cutoff)) {
    rejected = true;
    return {};
  }
  int64_t transpositions = 0;
  size_t p_word = 0;
  uint64_t p_bits = p_flag[0];
  for (size_t t_word = 0; t_word < t_flag.size(); ++t_word) {
    for (uint64_t t_bits = t_flag[t_word]; t_bits != 0; t_bits &= t_bits - 1) {
      while (p_bits == 0) {
        p_bits = p_flag[++p_word];
      }
      transpositions += p[p_word * kWordBits + std::countr_zero(p_bits)] !=
                        t[t_word * kWordBits + std::countr_zero(t_bits)];
      p_bits &= p_bits - 1;
    }
  }
  return {.common = common, .transpositions = transpositions};
}

template<typename Unit>
Matches MatchTrimmed(std::basic_string_view<Unit> p,
                     std::basic_string_view<Unit> t, int64_t bound,
                     int64_t p_len, int64_t t_len, double score_cutoff,
                     int64_t prefix, const uint64_t* pattern_masks,
                     bool& rejected) {
  const bool word = p.size() <= kWordBits && t.size() <= kWordBits;
  if constexpr (std::is_same_v<Unit, char32_t>) {
    if (word) {
      return Resolve<LanesAxis>(p.size(), [&]<size_t kLanes> IRS_FORCE_INLINE {
        return MatchWord(CodePointMasks<kLanes>{p.data()}, p, t, bound, p_len,
                         t_len, score_cutoff, prefix, rejected);
      });
    }
    return MatchBlock(CodePointMasks<kWordBits>{p.data()}, p, t, bound, p_len,
                      t_len, score_cutoff, prefix, rejected);
  } else {
    std::array<uint64_t, kAlphabet> word_masks;
    std::vector<uint64_t> block_masks;
    if (!pattern_masks) {
      if (word) {
        word_masks.fill(0);
        SetMasks(p, word_masks.data());
        pattern_masks = word_masks.data();
      } else {
        block_masks.resize(static_cast<size_t>(Words(p.size())) * kAlphabet);
        SetMasks(p, block_masks.data());
        pattern_masks = block_masks.data();
      }
    }
    const ByteMasks masks{pattern_masks};
    if (word) {
      return MatchWord(masks, p, t, bound, p_len, t_len, score_cutoff, prefix,
                       rejected);
    }
    return MatchBlock(masks, p, t, bound, p_len, t_len, score_cutoff, prefix,
                      rejected);
  }
}

template<typename Unit>
double Jaro(std::basic_string_view<Unit> p, std::basic_string_view<Unit> t,
            double score_cutoff, bool cached, const uint64_t* pattern_masks) {
  const auto p_len = static_cast<int64_t>(p.size());
  const auto t_len = static_cast<int64_t>(t.size());
  if (!LengthFilter(p_len, t_len, score_cutoff)) {
    return 0.0;
  }
  if (p_len == 1 && t_len == 1) {
    return static_cast<double>(p[0] == t[0]);
  }
  const int64_t bound = TrimToBound(p, t);
  int64_t prefix = 0;
  if (!cached) {
    prefix = absl::c_mismatch(p, t).first - p.begin();
    p.remove_prefix(static_cast<size_t>(prefix));
    t.remove_prefix(static_cast<size_t>(prefix));
  }
  Matches matches{.common = prefix, .transpositions = 0};
  if (!p.empty() && !t.empty()) {
    bool rejected = false;
    matches = MatchTrimmed(p, t, bound, p_len, t_len, score_cutoff, prefix,
                           pattern_masks, rejected);
    if (rejected) {
      return 0.0;
    }
  }
  return Cutoff(
    Similarity(p_len, t_len, matches.common, matches.transpositions),
    score_cutoff);
}

template<typename Unit>
double JaroWinkler(std::basic_string_view<Unit> p,
                   std::basic_string_view<Unit> t, double score_cutoff,
                   bool cached, const uint64_t* pattern_masks) {
  const auto max_prefix = std::min<size_t>({p.size(), t.size(), 4});
  size_t prefix = 0;
  while (prefix < max_prefix && t[prefix] == p[prefix]) {
    ++prefix;
  }
  double jaro_cutoff = score_cutoff;
  if (jaro_cutoff > 0.7) {
    const double prefix_sim = static_cast<double>(prefix) * kPrefixWeight;
    jaro_cutoff =
      prefix_sim >= 1.0
        ? 0.7
        : std::max(0.7, (prefix_sim - jaro_cutoff) / (prefix_sim - 1.0) -
                          kCutoffSlack);
  }
  double sim = Jaro(p, t, jaro_cutoff, cached, pattern_masks);
  if (sim > 0.7) {
    sim += static_cast<double>(prefix) * kPrefixWeight * (1.0 - sim);
  }
  return Cutoff(sim, score_cutoff);
}

template<typename F>
double ByUnits(std::string_view s1, std::string_view s2, F&& f) {
  const bool ascii1 = utf8_utils::IsAscii(s1.data(), s1.size());
  const bool ascii2 = utf8_utils::IsAscii(s2.data(), s2.size());
  if (ascii1 && ascii2) {
    return f(s1, s2);
  }
  if (ascii1) {
    const Units<char, 0> t{s2};
    return f(s1, t.View());
  }
  if (ascii2) {
    const Units<char, 0> p{s1};
    return f(p.View(), s2);
  }
  const Units<char32_t, kWordBits> p{s1};
  const Units<char32_t, 0> t{s2};
  return f(p.View(), t.View());
}

}  // namespace

double JaroSimilarity(std::string_view s1, std::string_view s2,
                      double score_cutoff) {
  return ByUnits(s1, s2, [&](auto p, auto t) {
    return Jaro(p, t, score_cutoff, false, nullptr);
  });
}

double JaroWinklerSimilarity(std::string_view s1, std::string_view s2,
                             double score_cutoff) {
  return ByUnits(s1, s2, [&](auto p, auto t) {
    return JaroWinkler(p, t, score_cutoff, false, nullptr);
  });
}

JaroPattern::JaroPattern(std::string pattern)
  : _ascii{utf8_utils::IsAscii(pattern.data(), pattern.size())} {
  _code_points.resize(pattern.size() + kWordBits);
  _code_points.resize(
    DecodePadded(std::string_view{pattern}, _code_points.data(), kWordBits) +
    kWordBits);
  if (_ascii) {
    _bytes = std::move(pattern);
  } else {
    _bytes.resize_and_overwrite(
      pattern.size() + kStoreSlack<char>, [&](char* out, size_t) {
        return DecodePadded(std::string_view{pattern}, out, 0);
      });
  }
  _masks.resize(static_cast<size_t>(std::max<int64_t>(
                  1, Words(static_cast<int64_t>(_bytes.size())))) *
                kAlphabet);
  SetMasks(_bytes, _masks.data());
}

std::u32string_view JaroPattern::CodePointView() const noexcept {
  return {_code_points.data(), _code_points.size() - kWordBits};
}

template<typename F>
double JaroPattern::Match(std::string_view text, F&& f) const {
  if (utf8_utils::IsAscii(text.data(), text.size())) {
    return f(std::string_view{_bytes}, text, _masks.data());
  }
  if (_ascii) {
    const Units<char, 0> t{text};
    return f(std::string_view{_bytes}, t.View(), _masks.data());
  }
  const Units<char32_t, 0> t{text};
  return f(CodePointView(), t.View(), nullptr);
}

double JaroPattern::Jaro(std::string_view text, double score_cutoff) const {
  return Match(text, [&](auto p, auto t, const uint64_t* masks) {
    return irs::Jaro(p, t, score_cutoff, true, masks);
  });
}

double JaroPattern::JaroWinkler(std::string_view text,
                                double score_cutoff) const {
  return Match(text, [&](auto p, auto t, const uint64_t* masks) {
    return irs::JaroWinkler(p, t, score_cutoff, true, masks);
  });
}

}  // namespace irs
