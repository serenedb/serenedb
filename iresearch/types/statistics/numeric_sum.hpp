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

#include "iresearch/types/hugeint.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "iresearch/vector/validity_range.hpp"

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

struct Int64Sum {
  int64_t sum = 0;

  template<typename T>
  void Add(T value) {
    sum += static_cast<int64_t>(value);
  }
  int64_t Total() const { return sum; }
};

template<typename T>
IRS_FORCE_INLINE T ValueOrZero(T value, bool is_valid) {
  if constexpr (std::is_same_v<T, hugeint_t>) {
    return hugeint_t(is_valid ? value.upper : 0, is_valid ? value.lower : 0);
  } else {
    return is_valid ? value : T(0);
  }
}

template<typename Sum, typename T>
Sum AddUpValues(const T* values, const ValidityMask& validity, idx_t from,
                idx_t to) {
  return irs::WithAvx512([&]() IRS_FORCE_INLINE -> Sum {
    Sum sum;
    const auto add_valid = [&](idx_t row, idx_t end) IRS_FORCE_INLINE {
      for (; row < end; ++row) {
        sum.Add(values[row]);
      }
    };
    if (validity.CannotHaveNull()) {
      add_valid(from, to);
      return sum;
    }
    for (const auto [row, rows, valid] : ValidityWords(validity, from, to)) {
      if (valid == ValidityMask::EntryWithValidBits(rows)) {
        continue;
      }
      add_valid(from, row);
      for (idx_t i = 0; i < rows; ++i) {
        sum.Add(ValueOrZero(values[row + i], (valid >> i) & 1));
      }
      from = row + rows;
    }
    add_valid(from, to);
    return sum;
  });
}

template<typename T>
std::optional<hugeint_t> SumOfValues(const T* values,
                                     const ValidityMask& validity, idx_t from,
                                     idx_t to) {
  return AddUpValues<ValueSum<T>>(values, validity, from, to).Total();
}

}  // namespace duckdb
