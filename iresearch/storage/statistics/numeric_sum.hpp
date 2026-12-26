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

#include <optional>
#include <type_traits>

#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/validity_range.hpp"
#include "iresearch/utils/cpu_features.hpp"

namespace duckdb {

template<typename T>
inline constexpr bool SUMMABLE =
  std::is_same_v<T, hugeint_t> ||
  (std::is_integral_v<T> && !std::is_same_v<T, bool>);

template<typename T>
struct ValueSum {
  std::conditional_t<std::is_signed_v<T>, int64_t, uint64_t> sum = 0;

  void Add(T value) { sum += value; }
  hugeint_t Total() const { return Hugeint::Convert(sum); }
};

template<>
struct ValueSum<int64_t> : HugeintHalves<int64_t> {};

template<>
struct ValueSum<uint64_t> : HugeintHalves<uint64_t> {};

template<>
struct ValueSum<hugeint_t> {
  HugeintHalves<int64_t> upper;
  HugeintHalves<uint64_t> lower;

  void Add(hugeint_t value) {
    upper.Add(value.upper);
    lower.Add(value.lower);
  }

  std::optional<hugeint_t> Total() const {
    const auto low = lower.Total();
    const auto high = upper.Total() + hugeint_t(low.upper);
    if (!high.FitsInt64()) {
      return std::nullopt;
    }
    return hugeint_t(static_cast<int64_t>(high.lower), low.lower);
  }
};

template<typename T>
IRS_FORCE_INLINE std::optional<hugeint_t> AddUpValues(
  const T* values, const ValidityMask& validity, idx_t from, idx_t to) {
  ValueSum<T> sum;
  if (validity.CannotHaveNull()) {
    for (idx_t row = from; row < to; ++row) {
      sum.Add(values[row]);
    }
    return sum.Total();
  }
  ForEachWord(validity, from, to,
              [&](idx_t row, idx_t rows, validity_t valid) IRS_FORCE_INLINE {
                for (idx_t bit = 0; bit < rows; ++bit) {
                  sum.Add((valid >> bit) & 1 ? values[row + bit] : T(0));
                }
              });
  return sum.Total();
}

template<typename T>
IRS_TARGET_AVX512 std::optional<hugeint_t> AddUpValuesAvx512(
  const T* values, const ValidityMask& validity, idx_t from, idx_t to) {
  return AddUpValues(values, validity, from, to);
}

template<typename T>
std::optional<hugeint_t> SumOfValues(const T* values,
                                     const ValidityMask& validity, idx_t from,
                                     idx_t to) {
  return irs::HasAvx512() ? AddUpValuesAvx512(values, validity, from, to)
                          : AddUpValues(values, validity, from, to);
}

}  // namespace duckdb
