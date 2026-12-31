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
#include <cstdint>
#include <span>

#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

struct PackedBins {
  using Word = uint64_t;
  static constexpr bool ADDS = true;
  static constexpr idx_t BINS_PER_WORD = 32;
  static constexpr uint32_t MAXIMUM = 3;

  static void Add(Word words[], const uint32_t bin, const uint64_t amount) {
    auto& word = words[bin / BINS_PER_WORD];
    const auto shift = bin % BINS_PER_WORD * 2;
    const auto load = uint32_t(word >> shift) & MAXIMUM;
    const auto sum = uint32_t(std::min<uint64_t>(load + amount, MAXIMUM));
    word ^= uint64_t(load ^ sum) << shift;
  }
  static void AddRow(Word words[], const uint32_t bin) {
    auto& word = words[bin / BINS_PER_WORD];
    const auto shift = bin % BINS_PER_WORD * 2;
    word |= (1 + 2 * (word >> shift & 1)) << shift;
  }
  static uint32_t Get(const Word words[], const uint32_t bin) {
    return uint32_t(words[bin / BINS_PER_WORD] >> (bin % BINS_PER_WORD * 2)) &
           MAXIMUM;
  }
  static idx_t KeptLoad(std::span<const Word> words, uint64_t low);
  static idx_t CountLoneRows(std::span<const Word> words);
};

}  // namespace duckdb
