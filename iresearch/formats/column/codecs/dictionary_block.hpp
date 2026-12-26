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

#include <bit>
#include <cstdint>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/utils/default_init_allocator.hpp>
#include <iresearch/utils/simd.hpp>
#include <span>

#include "iresearch/formats/column/codecs/codec_type.hpp"
#include "iresearch/formats/column/codecs/compression_function.hpp"

namespace irs::codecs {

constexpr bool IsTextDictionary(duckdb::CompressionType type) noexcept {
  return IsText(type) && ShapeOf(type) == Shape::Dictionary;
}

inline constexpr size_t kCountsAlignment = 32;

template<typename T, typename Match>
void MatchCounts(std::span<const T> counts, T least, T most, Match&& match) {
  using Lanes = simd::Vec<T, kCountsAlignment / sizeof(T)>;
  for (size_t entry = 0; entry < counts.size(); entry += simd::kLanes<Lanes>) {
    const auto lanes = simd::Load<Lanes>(counts.data() + entry);
    match(entry, uint32_t{simd::MoveMask((lanes >= least) & (lanes <= most))});
  }
}

template<typename T>
void ListEntries(std::span<const T> counts, T least, T most,
                 ScratchVector<duckdb::sel_t>& entries) {
  entries.resize(counts.size());
  auto* listed = entries.data();
  MatchCounts(counts, least, most, [&](size_t first, uint32_t matched) {
    for (; matched != 0; matched &= matched - 1) {
      *listed++ = static_cast<duckdb::sel_t>(first + std::countr_zero(matched));
    }
  });
  entries.resize(listed - entries.data());
}

struct DictionaryBlock : SegmentScanState {
  virtual uint32_t EntryCount() const noexcept = 0;
  virtual void CountRows(duckdb::idx_t start, duckdb::idx_t count,
                         const duckdb::SelectionVector* rows,
                         duckdb::idx_t row_count, uint32_t* counts) = 0;
  virtual duckdb::idx_t FilterEntries(
    const duckdb::TableFilter& filter,
    duckdb::TableFilterState& filter_state) = 0;
  virtual duckdb::idx_t DropRejected(std::span<uint32_t> counts) const = 0;
  virtual void ReadEntries(const duckdb::SelectionVector& entries,
                           duckdb::idx_t count, duckdb::Vector& result) = 0;
  virtual void FindEntries(std::span<const duckdb::string_t> keys,
                           uint32_t* entries) = 0;
};

}  // namespace irs::codecs
