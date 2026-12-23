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

#include <absl/base/internal/endian.h>

#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "iresearch/common/hugeint.hpp"
#include "iresearch/common/radix.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/uhugeint.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {

struct StoredTextWord {
  uint64_t bytes;
};

template<typename T>
inline constexpr size_t kOrderedWords = sizeof(T) > sizeof(uint64_t) ? 2 : 1;

template<size_t Part, typename T>
IRS_FORCE_INLINE inline uint64_t OrderedWord(const T& value) {
  constexpr uint64_t kSign = uint64_t{1} << 63;
  if constexpr (std::is_same_v<T, duckdb::interval_t>) {
    constexpr uint32_t kShortSign = uint32_t{1} << 31;
    const auto [months, days, micros] = value.Normalize();
    if constexpr (Part == 0) {
      return uint64_t{static_cast<uint32_t>(months) ^ kShortSign} << 32 |
             (static_cast<uint32_t>(days) ^ kShortSign);
    } else {
      return static_cast<uint64_t>(micros) ^ kSign;
    }
  } else if constexpr (std::is_same_v<T, duckdb::hugeint_t>) {
    return Part == 0 ? static_cast<uint64_t>(value.upper) ^ kSign : value.lower;
  } else if constexpr (std::is_same_v<T, duckdb::uhugeint_t>) {
    return Part == 0 ? value.upper : value.lower;
  } else if constexpr (std::is_same_v<T, StoredTextWord>) {
    return absl::big_endian::ToHost64(value.bytes);
  } else if constexpr (std::is_same_v<T, float>) {
    return duckdb::Radix::EncodeFloat(value);
  } else if constexpr (std::is_same_v<T, double>) {
    return duckdb::Radix::EncodeDouble(value);
  } else if constexpr (std::is_signed_v<T>) {
    return static_cast<uint64_t>(static_cast<int64_t>(value)) ^ kSign;
  } else {
    return value;
  }
}

inline size_t OrderedWordsOf(duckdb::PhysicalType type) {
  if (!duckdb::TypeIsConstantSize(type)) {
    return 0;
  }
  return duckdb::GetTypeIdSize(type) > sizeof(uint64_t) ? 2 : 1;
}

inline bool IsEncodedKey(const duckdb::LogicalType& type) {
  const auto physical = type.InternalType();
  return physical != duckdb::PhysicalType::VARCHAR &&
         OrderedWordsOf(physical) == 0;
}

}  // namespace irs
