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
#include "iresearch/common/vector/unified_vector_format.hpp"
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

template<size_t Part, typename T, typename Use>
void WithOrderedWords(const duckdb::UnifiedVectorFormat& format, uint64_t flip,
                      uint64_t null_word, Use&& use) {
  const auto& sel = *format.sel;
  const auto word_at = [data = duckdb::UnifiedVectorFormat::GetData<T>(format),
                        flip](size_t at) {
    return OrderedWord<Part>(data[at]) ^ flip;
  };
  if (!format.validity.CannotHaveNull()) {
    use([&sel, &validity = format.validity, word_at, null_word](size_t row) {
      const auto at = sel.get_index(row);
      return validity.RowIsValid(at) ? word_at(at) : null_word;
    });
  } else if (sel.IsSet()) {
    use([&sel, word_at](size_t row) {
      return word_at(sel.get_index_unsafe(row));
    });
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

inline bool IsEncodedKey(const duckdb::LogicalType& type) {
  const auto physical = type.InternalType();
  return physical != duckdb::PhysicalType::VARCHAR &&
         OrderedWordsOf(physical) == 0;
}

}  // namespace irs
