////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/hash/stable_hash.h>

#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/common/hugeint.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/datetime.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/uhugeint.hpp"
#include "iresearch/utils/shared.hpp"

namespace duckdb {

inline constexpr hash_t kNullHash = 0xbf58476d1ce4e5b9;

template<typename T>
IRS_FORCE_INLINE inline uint64_t WordOf(T value) {
  static_assert(std::is_arithmetic_v<T> || std::is_enum_v<T>);
  if constexpr (std::is_enum_v<T>) {
    return WordOf(std::to_underlying(value));
  } else if constexpr (std::is_floating_point_v<T>) {
    using Bits =
      std::conditional_t<sizeof(T) == sizeof(uint64_t), uint64_t, uint32_t>;
    const T normal = value == T(0)       ? T(0)
                     : std::isnan(value) ? std::numeric_limits<T>::quiet_NaN()
                                         : value;
    return std::bit_cast<Bits>(normal);
  } else if constexpr (sizeof(T) == sizeof(uint64_t)) {
    return static_cast<uint64_t>(value);
  } else {
    return static_cast<uint32_t>(value);
  }
}

template<typename T>
IRS_FORCE_INLINE inline hash_t Hash(T value) {
  return absl::stable_hash::HashWord(WordOf(value));
}

template<>
IRS_FORCE_INLINE inline hash_t Hash(hugeint_t value) {
  return absl::stable_hash::HashBlock(value.lower,
                                      static_cast<uint64_t>(value.upper));
}

template<>
IRS_FORCE_INLINE inline hash_t Hash(uhugeint_t value) {
  return absl::stable_hash::HashBlock(value.lower, value.upper);
}

template<>
IRS_FORCE_INLINE inline hash_t Hash(interval_t value) {
  int64_t months;
  int64_t days;
  int64_t micros;
  value.Normalize(months, days, micros);
  return absl::stable_hash::HashBlock(
    static_cast<uint64_t>(months),
    static_cast<uint64_t>(days * Interval::MICROS_PER_DAY + micros));
}

template<>
IRS_FORCE_INLINE inline hash_t Hash(dtime_tz_t value) {
  return Hash(value.bits);
}

template<>
IRS_FORCE_INLINE inline hash_t Hash(string_t value) {
  return value.IsInlined()
           ? absl::stable_hash::HashBlock<absl::stable_hash::kInlineKey>(
               absl::stable_hash::LoadBlock(&value))
           : absl::stable_hash::HashLong(value.GetData(), value.GetSize());
}

IRS_FORCE_INLINE inline hash_t Hash(std::string_view value) {
  return absl::stable_hash::HashBytes(value.data(), value.size());
}

IRS_FORCE_INLINE inline hash_t Hash(const char* data, size_t size) {
  return absl::stable_hash::HashBytes(data, size);
}

template<>
IRS_FORCE_INLINE inline hash_t Hash(const char* value) {
  return Hash(value, std::strlen(value));
}

}  // namespace duckdb
