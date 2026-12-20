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

#pragma once

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <tuple>
#include <type_traits>

#include "iresearch/formats/column/codecs/numeric/alp_algorithm.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/cpu_features.hpp"

namespace irs::codecs::alp {

inline constexpr size_t kMaxCandidates = 5;
inline constexpr size_t kMaxWorseCandidates = 2;
inline constexpr size_t kChosenBySamples = 32;
inline constexpr uint64_t kOverLimit = std::numeric_limits<uint64_t>::max();

template<typename Integer, typename T>
inline constexpr T kLargest =
  static_cast<T>(uint64_t{1} << (8 * sizeof(Integer) - 1)) *
  (1 - std::numeric_limits<T>::epsilon() / 2);

template<typename Integer, typename T>
IRS_FORCE_INLINE Integer EncodeValue(T value, Exponents exponents) noexcept {
  const T scaled = value * Decimals<T>::kPowers[exponents.exponent] *
                   Decimals<T>::kFractions[exponents.factor];
  return std::abs(scaled) <= kLargest<Integer, T>
           ? static_cast<Integer>(std::llrint(scaled))
           : Integer{0};
}

template<typename T>
IRS_FORCE_INLINE bool SameBits(T a, T b) noexcept {
  using Word =
    std::conditional_t<sizeof(T) == sizeof(uint32_t), uint32_t, uint64_t>;
  return std::bit_cast<Word>(a) == std::bit_cast<Word>(b);
}

template<typename Integer, typename T>
uint64_t EstimateBits(std::span<const T> values, Exponents exponents,
                      uint64_t limit, size_t least_encoded) noexcept {
  constexpr uint64_t kExceptionBits = 8 * (sizeof(T) + sizeof(uint16_t));
  constexpr size_t kProbe = 8;
  size_t encoded = 0;
  size_t exceptions = 0;
  int64_t least = std::numeric_limits<int64_t>::max();
  int64_t most = std::numeric_limits<int64_t>::min();
  const auto encode = [&](std::span<const T> part) {
    for (const T value : part) {
      const int64_t integer = EncodeValue<Integer>(value, exponents);
      if (SameBits(DecodeValue<T>(integer, exponents), value)) {
        ++encoded;
        least = std::min(least, integer);
        most = std::max(most, integer);
      } else {
        ++exceptions;
      }
    }
  };
  const auto total = [&] {
    const uint64_t range =
      encoded == 0 ? 0
                   : static_cast<uint64_t>(most) - static_cast<uint64_t>(least);
    return values.size() * std::bit_width(range) + exceptions * kExceptionBits;
  };
  const size_t probe = limit < values.size() * kExceptionBits / 2
                         ? std::min(values.size(), kProbe)
                         : 0;
  encode(values.first(probe));
  if (total() > limit) {
    return kOverLimit;
  }
  encode(values.subspan(probe));
  return encoded < least_encoded ? kOverLimit : total();
}

struct Candidate {
  Exponents exponents;
  uint64_t appearances = 0;
  uint64_t bits = 0;

  bool operator<(const Candidate& other) const noexcept {
    const auto rank = [](const Candidate& c) {
      return std::tuple{~c.appearances, c.bits, -c.exponents.exponent,
                        -c.exponents.factor};
    };
    return rank(*this) < rank(other);
  }
};

enum class Conversion : uint8_t {
  Narrow,
  Short,
  Wide,
};

inline constexpr unsigned kShortBits = 52;
inline constexpr double kShortBias = 0x1.8p52;

template<unsigned kBits>
constexpr bool Fits(uint64_t base, unsigned bits) noexcept {
  constexpr uint64_t kHalf = uint64_t{1} << (kBits - 1);
  return bits <= kBits && base + kHalf <= 2 * kHalf - (uint64_t{1} << bits);
}

template<bool kNative>
IRS_FORCE_INLINE double ToDouble(uint64_t word) noexcept {
  if constexpr (kNative) {
    return static_cast<double>(static_cast<int64_t>(word));
  } else {
    constexpr double kLow = 0x1p52;
    constexpr double kHigh = 0x1p84 + 0x1p63;
    const auto low = std::bit_cast<double>(word % (uint64_t{1} << 32) |
                                           std::bit_cast<uint64_t>(kLow));
    const auto high =
      std::bit_cast<double>(word >> 32 ^ std::bit_cast<uint64_t>(kHigh));
    return high - (kHigh + kLow) + low;
  }
}

template<Conversion kConversion, bool kNative, typename T, typename Offset>
IRS_FORCE_INLINE void Convert(const Offset* IRS_RESTRICT integers, size_t count,
                              uint64_t rest, T factor, T fraction,
                              T* IRS_RESTRICT out) noexcept {
  constexpr bool kWhole = sizeof(Offset) == sizeof(uint64_t);
#pragma clang loop interleave_count(4)
  for (size_t i = 0; i < count; ++i) {
    const uint64_t word = integers[i] + (kWhole ? 0 : rest);
    T value;
    if constexpr (kConversion == Conversion::Narrow) {
      value = static_cast<T>(static_cast<int32_t>(integers[i]));
    } else if constexpr (kConversion == Conversion::Short) {
      value = static_cast<T>(std::bit_cast<double>(word) - kShortBias);
    } else {
      value = static_cast<T>(ToDouble<kNative>(word));
    }
    out[i] = value * factor * fraction;
  }
}

template<Conversion kConversion, typename T, typename Offset>
void ConvertBaseline(const Offset* integers, size_t count, uint64_t rest,
                     T factor, T fraction, T* out) noexcept {
#if defined(__x86_64__)
  constexpr bool kNative = false;
#else
  constexpr bool kNative = true;
#endif
  Convert<kConversion, kNative>(integers, count, rest, factor, fraction, out);
}

#if defined(__x86_64__)
template<Conversion kConversion, typename T, typename Offset>
IRS_TARGET_AVX512 void ConvertAvx512(const Offset* integers, size_t count,
                                     uint64_t rest, T factor, T fraction,
                                     T* out) noexcept {
  Convert<kConversion, true>(integers, count, rest, factor, fraction, out);
}
#endif

template<Conversion kConversion, typename T, typename Offset>
auto ConverterOf(bitpack::BlockLevel level) noexcept {
#if defined(__x86_64__)
  if (level == bitpack::BlockLevel::Avx512) {
    return &ConvertAvx512<kConversion, T, Offset>;
  }
#endif
  return &ConvertBaseline<kConversion, T, Offset>;
}

template<typename Integer, typename T>
std::vector<Exponents> FindCandidates(
  std::span<const ScratchVector<T>> samples) {
  constexpr uint8_t kMax = Decimals<T>::kMaxExponent;
  constexpr size_t kLeastEncoded = 2;
  std::array<std::array<uint64_t, kMax + 1>, kMax + 1> appearances{};
  Exponents previous{.exponent = kMax, .factor = kMax};
  for (const auto& sample : samples) {
    Candidate best{
      .exponents = {.exponent = kMax, .factor = kMax},
      .bits = sample.size() * 8 * (2 * sizeof(T) + sizeof(uint16_t)),
    };
    const auto consider = [&](Exponents exponents) {
      const Candidate candidate{
        .exponents = exponents,
        .bits =
          EstimateBits<Integer, T>(sample, exponents, best.bits, kLeastEncoded),
      };
      if (candidate < best) {
        best = candidate;
      }
    };
    consider(previous);
    for (int exponent = kMax; exponent >= 0; --exponent) {
      for (int factor = exponent; factor >= 0; --factor) {
        consider({.exponent = static_cast<uint8_t>(exponent),
                  .factor = static_cast<uint8_t>(factor)});
      }
    }
    previous = best.exponents;
    ++appearances[best.exponents.exponent][best.exponents.factor];
  }

  std::vector<Candidate> found;
  found.reserve(samples.size());
  for (uint8_t exponent = 0; exponent <= kMax; ++exponent) {
    for (uint8_t factor = 0; factor <= exponent; ++factor) {
      if (const auto count = appearances[exponent][factor]) {
        found.push_back({
          .exponents = {.exponent = exponent, .factor = factor},
          .appearances = count,
        });
      }
    }
  }
  absl::c_sort(found);
  found.resize(std::min(found.size(), kMaxCandidates));
  std::vector<Exponents> candidates;
  candidates.reserve(found.size());
  for (const auto& candidate : found) {
    candidates.push_back(candidate.exponents);
  }
  return candidates;
}

template<typename Integer, typename T>
Exponents ChooseExponents(std::span<const Exponents> candidates,
                          std::span<const T> values) noexcept {
  SDB_ASSERT(!candidates.empty() && !values.empty());
  if (candidates.size() == 1) {
    return candidates[0];
  }
  std::array<T, kChosenBySamples> samples;
  size_t count = 0;
  const size_t step = (values.size() + kChosenBySamples - 1) / kChosenBySamples;
  for (size_t i = 0; i < values.size(); i += step) {
    samples[count++] = values[i];
  }
  Exponents best;
  uint64_t least = kOverLimit;
  size_t worse = 0;
  for (const auto candidate : candidates) {
    const auto bits = EstimateBits<Integer, T>(std::span{samples}.first(count),
                                               candidate, least, 0);
    if (bits < least) {
      least = bits;
      best = candidate;
      worse = 0;
    } else if (++worse == kMaxWorseCandidates) {
      break;
    }
  }
  return best;
}

template<typename Integer, typename T>
Encoded<Integer> Encode(std::span<const T> values, Exponents exponents,
                        Integer* integers, uint16_t* exceptions) noexcept {
  SDB_ASSERT(values.size() <= size_t{1} << 16);
  Encoded<Integer> encoded;
  for (size_t i = 0; i != values.size(); ++i) {
    const auto integer = EncodeValue<Integer>(values[i], exponents);
    integers[i] = integer;
    exceptions[encoded.exceptions] = static_cast<uint16_t>(i);
    encoded.exceptions +=
      !SameBits(DecodeValue<T>(integer, exponents), values[i]);
  }
  size_t first = 0;
  while (first != encoded.exceptions && exceptions[first] == first) {
    ++first;
  }
  if (first != values.size()) {
    encoded.substitute = integers[first];
  }
  for (size_t i = 0; i != encoded.exceptions; ++i) {
    integers[exceptions[i]] = encoded.substitute;
  }
  return encoded;
}

template<typename Integer>
Frame<Integer> FrameOf(std::span<const Integer> integers) noexcept {
  using Offset = std::make_unsigned_t<Integer>;
  SDB_ASSERT(!integers.empty());
  auto least = integers[0];
  auto most = least;
  for (const auto integer : integers) {
    least = std::min(least, integer);
    most = std::max(most, integer);
  }
  const auto range =
    static_cast<Offset>(static_cast<Offset>(most) - static_cast<Offset>(least));
  return {.base = least, .bits = static_cast<uint8_t>(std::bit_width(range))};
}

template<typename T, typename Offset>
Decoder<T, Offset>::Decoder(Exponents exponents, int64_t base,
                            unsigned bits) noexcept
  : Decoder{bitpack::BestBlockLevel(), exponents, base, bits} {}

template<typename T, typename Offset>
Decoder<T, Offset>::Decoder(bitpack::BlockLevel level, Exponents exponents,
                            int64_t base, unsigned bits) noexcept
  : _factor{Decimals<T>::kPowers[exponents.factor]},
    _fraction{Decimals<T>::kFractions[exponents.exponent]} {
  constexpr bool kNarrow = sizeof(Offset) == sizeof(uint32_t);
  auto word = static_cast<uint64_t>(base);
  if constexpr (kNarrow) {
    if (Fits<32>(word, bits)) {
      _convert = ConverterOf<Conversion::Narrow, T, Offset>(level);
      _base = static_cast<Offset>(word);
      return;
    }
  }
  if (Fits<kShortBits>(word, bits)) {
    _convert = ConverterOf<Conversion::Short, T, Offset>(level);
    word += std::bit_cast<uint64_t>(kShortBias);
  } else {
    _convert = ConverterOf<Conversion::Wide, T, Offset>(level);
  }
  if constexpr (kNarrow) {
    _rest = word;
  } else {
    _base = word;
  }
}

}  // namespace irs::codecs::alp
