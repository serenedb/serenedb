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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/vector/validity_mask.hpp"

namespace duckdb {

template<typename T>
IRS_FORCE_INLINE T ValueOr(const T& slot, bool is_valid, T other) {
  if constexpr (std::is_same_v<T, bool>) {
    const auto byte = reinterpret_cast<const uint8_t&>(slot);
    return is_valid ? byte != 0 : other;
  } else if constexpr (requires { T(slot.upper, slot.lower); }) {
    const T value = slot;
    return T(is_valid ? value.upper : other.upper,
             is_valid ? value.lower : other.lower);
  } else {
    const T value = slot;
    return is_valid ? value : other;
  }
}

class ValidityWords {
 public:
  ValidityWords(const ValidityMask& mask, idx_t from, idx_t to)
    : mask(mask), from(from), to(to) {}

  struct Word {
    idx_t row;
    idx_t rows;
    validity_t valid;
  };

  struct Iterator {
    static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;

    const ValidityWords& words;
    idx_t row;

    IRS_FORCE_INLINE Word operator*() const {
      const auto shift = row % BITS;
      const auto rows = std::min(BITS - shift, words.to - row);
      const auto word = words.mask.GetValidityEntryUnsafe(row / BITS) >> shift;
      return {row, rows, word & ValidityMask::EntryWithValidBits(rows)};
    }
    IRS_FORCE_INLINE Iterator& operator++() {
      row = std::min(row - row % BITS + BITS, words.to);
      return *this;
    }
    IRS_FORCE_INLINE bool operator==(const Iterator& other) const {
      return row == other.row;
    }
  };

  Iterator begin() const { return {*this, from}; }
  Iterator end() const { return {*this, to}; }

 private:
  const ValidityMask& mask;
  idx_t from;
  idx_t to;
};

}  // namespace duckdb
