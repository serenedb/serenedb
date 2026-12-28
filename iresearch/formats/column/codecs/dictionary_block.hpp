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

#include <cstdint>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <span>

#include "iresearch/formats/column/codecs/codec_type.hpp"
#include "iresearch/formats/column/codecs/compression_function.hpp"

namespace irs::codecs {

constexpr bool CountsTexts(duckdb::CompressionType type,
                           uint64_t rows) noexcept {
  return rows > STANDARD_VECTOR_SIZE && IsText(type) &&
         ShapeOf(type) == Shape::Dictionary;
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
  virtual void FindEntries(std::span<const duckdb::string_t> sorted_keys,
                           std::span<const uint8_t> counts, uint8_t most,
                           uint32_t* entries) = 0;
};

}  // namespace irs::codecs
