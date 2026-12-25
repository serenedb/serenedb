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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "iresearch/common/hugeint.hpp"
#include "iresearch/common/radix.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/uhugeint.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {

struct StoredTextWord {
  uint64_t bytes;
};

template<typename T>
inline constexpr size_t kOrderedWords = sizeof(T) > sizeof(uint64_t) ? 2 : 1;

template<typename T>
using OrderedWordOf = std::conditional_t<
  sizeof(T) == sizeof(uint8_t), uint8_t,
  std::conditional_t<sizeof(T) == sizeof(uint16_t), uint16_t,
                     std::conditional_t<sizeof(T) == sizeof(uint32_t), uint32_t,
                                        uint64_t>>>;

template<typename Visit>
void VisitOrderedWord(size_t bytes, const Visit& visit) {
  switch (bytes) {
    case sizeof(uint8_t):
      return visit.template operator()<uint8_t>();
    case sizeof(uint16_t):
      return visit.template operator()<uint16_t>();
    case sizeof(uint32_t):
      return visit.template operator()<uint32_t>();
    default:
      return visit.template operator()<uint64_t>();
  }
}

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
    using Word = OrderedWordOf<T>;
    constexpr auto kSignOfValue = static_cast<Word>(Word{1} << (8 * sizeof(T) - 1));
    return static_cast<Word>(static_cast<Word>(value) ^ kSignOfValue);
  } else {
    return value;
  }
}

template<size_t Part, typename T, typename Use>
void WithOrderedWords(const duckdb::UnifiedVectorFormat& format, uint64_t flip,
                      uint64_t null_word, Use&& use) {
  const auto word_at = [data = duckdb::UnifiedVectorFormat::GetData<T>(format),
                        flip](size_t at) {
    return OrderedWord<Part>(data[at]) ^ flip;
  };
  const auto& sel = *format.sel;
  if (!format.validity.CannotHaveNull()) {
    use([&sel, &validity = format.validity, word_at, null_word](size_t row) {
      const auto at = sel.get_index(row);
      return validity.RowIsValidUnsafe(at) ? word_at(at) : null_word;
    });
  } else if (sel.IsSet()) {
    use(
      [rows = sel.data(), word_at](size_t row) { return word_at(rows[row]); });
  } else {
    use(word_at);
  }
}

inline size_t OrderedWordsOf(duckdb::PhysicalType type) {
  if (!duckdb::TypeIsConstantSize(type)) {
    return 0;
  }
  return duckdb::GetTypeIdSize(type) > sizeof(uint64_t) ? 2 : 1;
}

inline size_t OrderedWordBytes(duckdb::PhysicalType type) {
  return duckdb::TypeIsConstantSize(type)
           ? std::min<size_t>(duckdb::GetTypeIdSize(type), sizeof(uint64_t))
           : sizeof(uint64_t);
}

inline bool IsEncodedKey(const duckdb::LogicalType& type) {
  const auto physical = type.InternalType();
  return physical != duckdb::PhysicalType::VARCHAR &&
         OrderedWordsOf(physical) == 0;
}

}  // namespace irs
