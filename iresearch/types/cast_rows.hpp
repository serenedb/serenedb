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

#include <algorithm>
#include <bit>
#include <cmath>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <numeric>
#include <type_traits>
#include <utility>

#include "iresearch/utils/compiler.hpp"

namespace irs::casts {

template<typename T>
concept Number = std::is_arithmetic_v<T> && !std::same_as<T, bool>;

template<typename T>
concept Integer = Number<T> && std::integral<T>;

inline constexpr int64_t kMaxWhole = int64_t{1} << 51;

inline constexpr double kBias = 0x1.8p52;

IRS_FORCE_INLINE inline double WholeToDouble(uint64_t whole) {
  return std::bit_cast<double>(whole + std::bit_cast<uint64_t>(kBias)) - kBias;
}

IRS_FORCE_INLINE inline uint64_t RoundToWhole(double value) {
  return std::bit_cast<uint64_t>(value + kBias) -
         std::bit_cast<uint64_t>(kBias);
}

template<std::floating_point Dst, Integer Upper>
IRS_FORCE_INLINE Dst WideToFloating(Upper upper, uint64_t lower) {
  constexpr uint64_t kSigned = std::signed_integral<Upper>;
  const auto bits = static_cast<uint64_t>(upper);
  const bool far = bits + (kSigned << 38) >= uint64_t{1} << (38 + kSigned);
  const uint64_t high = far ? static_cast<uint64_t>(upper >> 26) : bits;
  const uint64_t low =
    far ? bits << 38 | lower >> 26 | ((lower & 0x3FFFFFF) != 0) : lower;
  const double head = WholeToDouble(high << 13 | low >> 51) * 0x1p51;
  const double tail = WholeToDouble(low & (kMaxWhole - 1));
  const double scale = far ? 0x1p26 : 1.0;
  const double sum = head + tail;
  if constexpr (std::same_as<Dst, double>) {
    return sum * scale;
  } else {
    const double dropped = tail - (sum - head);
    const auto image = std::bit_cast<uint64_t>(sum);
    const uint64_t odd = image + ((dropped > 0) == (sum > 0) ? 1 : -1);
    const bool even = dropped != 0 && (image & 1) == 0;
    return static_cast<Dst>(std::bit_cast<double>(even ? odd : image) * scale);
  }
}

template<Integer Src, Integer Dst>
bool ConvertRows(const Src* IRS_RESTRICT in, size_t rows,
                 Dst* IRS_RESTRICT out) {
  using Word = std::make_unsigned_t<Src>;
  using From = std::numeric_limits<Src>;
  using To = std::numeric_limits<Dst>;
  constexpr auto kFirst = static_cast<Word>(
    std::cmp_less(From::min(), To::min()) ? static_cast<Src>(To::min())
                                          : From::min());
  constexpr auto kLast = static_cast<Word>(std::cmp_less(To::max(), From::max())
                                             ? static_cast<Src>(To::max())
                                             : From::max());
  constexpr auto kSpan = static_cast<Word>(kLast - kFirst);
  static_assert((kSpan & (kSpan + 1)) == 0);
  Word seen = 0;
  for (size_t i = 0; i < rows; ++i) {
    seen |= static_cast<Word>(static_cast<Word>(in[i]) - kFirst);
    out[i] = static_cast<Dst>(in[i]);
  }
  return seen <= kSpan;
}

template<std::floating_point Src, Integer Dst>
bool ConvertRows(const Src* IRS_RESTRICT in, size_t rows,
                 Dst* IRS_RESTRICT out) {
  using To = std::numeric_limits<Dst>;
  constexpr auto kFirst = static_cast<uint64_t>(
    std::max(std::saturating_cast<int64_t>(To::min()), -kMaxWhole));
  constexpr auto kLast = static_cast<uint64_t>(
    std::min(std::saturating_cast<int64_t>(To::max()), kMaxWhole - 1));
  constexpr uint64_t kSpan = kLast - kFirst;
  static_assert((kSpan & (kSpan + 1)) == 0);
  uint64_t seen = 0;
  for (size_t i = 0; i < rows; ++i) {
    const uint64_t whole = RoundToWhole(in[i]);
    seen |= whole - kFirst;
    out[i] = static_cast<Dst>(whole);
  }
  return seen <= kSpan;
}

inline bool ConvertRows(const double* IRS_RESTRICT in, size_t rows,
                        float* IRS_RESTRICT out) {
  bool fits = true;
  for (size_t i = 0; i < rows; ++i) {
    out[i] = static_cast<float>(in[i]);
    fits &= std::abs(out[i]) <= std::numeric_limits<float>::max();
  }
  return fits;
}

template<Integer Src, Integer Dst>
bool ScaleRows(const Src* IRS_RESTRICT in, size_t rows, int64_t factor,
               int64_t limit, Dst* IRS_RESTRICT out) {
  bool fits = true;
  for (size_t i = 0; i < rows; ++i) {
    fits &= std::cmp_less(in[i], limit);
    fits &= std::cmp_greater(in[i], -limit);
    out[i] = static_cast<Dst>(static_cast<uint64_t>(in[i]) *
                              static_cast<uint64_t>(factor));
  }
  return fits;
}

template<std::floating_point Src, Integer Dst>
bool ScaleRows(const Src* IRS_RESTRICT in, size_t rows, double factor,
               double limit, Dst* IRS_RESTRICT out) {
  const double max = std::min(limit, double{kMaxWhole});
  bool fits = true;
  for (size_t i = 0; i < rows; ++i) {
    const double value = __builtin_round(in[i] * factor);
    fits &= std::abs(value) < max;
    out[i] = static_cast<Dst>(RoundToWhole(value));
  }
  return fits;
}

template<Integer Dst>
constexpr int64_t QuotientLimit(int64_t divisor) {
  const auto max =
    std::saturating_cast<int64_t>(std::numeric_limits<Dst>::max());
  return std::saturating_mul(std::saturating_add(max, int64_t{1}), divisor);
}

template<std::signed_integral Src, Integer Dst>
bool DivideRows(const Src* IRS_RESTRICT in, size_t rows, int64_t divisor,
                int64_t limit, Dst* IRS_RESTRICT out) {
  const double inverse = 1.0 / static_cast<double>(divisor);
  const auto half = static_cast<uint64_t>(divisor / 2);
  const int64_t max = std::min(limit, kMaxWhole);
  bool fits = true;
  for (size_t i = 0; i < rows; ++i) {
    const int64_t value = in[i];
    const auto sign = static_cast<uint64_t>(value >> 63);
    const uint64_t numerator =
      (static_cast<uint64_t>(value) ^ sign) - sign + half;
    const double quotient =
      __builtin_floor((WholeToDouble(numerator) + 0.5) * inverse);
    fits &= static_cast<int64_t>(numerator) < max;
    if constexpr (std::unsigned_integral<Dst>) {
      fits &= value >= 0;
    }
    out[i] = static_cast<Dst>((RoundToWhole(quotient) ^ sign) - sign);
  }
  return fits;
}

template<std::signed_integral Src, std::floating_point Dst>
bool DivideRows(const Src* IRS_RESTRICT in, size_t rows, Dst divisor,
                Dst* IRS_RESTRICT out) {
  constexpr auto kMax = static_cast<uint64_t>(
    std::min(kMaxWhole, int64_t{1} << std::numeric_limits<Dst>::digits));
  uint64_t seen = 0;
  for (size_t i = 0; i < rows; ++i) {
    const auto value = static_cast<uint64_t>(in[i]);
    seen |= value + kMax;
    out[i] = static_cast<Dst>(WholeToDouble(value)) / divisor;
  }
  return seen < 2 * kMax;
}

}  // namespace irs::casts
