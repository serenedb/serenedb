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
#include <limits>
#include <span>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::codecs {

struct DictionaryBlock : SegmentScanState {
  static constexpr uint32_t kReadsTexts = std::numeric_limits<uint32_t>::max();

  virtual uint32_t EntryCount() const noexcept = 0;
  virtual void StartReading(bool again) = 0;
  virtual void CountRows(duckdb::idx_t start, duckdb::idx_t count,
                         const duckdb::SelectionVector* rows,
                         duckdb::idx_t row_count, uint32_t* counts) = 0;
  virtual duckdb::idx_t ReadFew(std::span<const duckdb::sel_t> rows,
                                duckdb::TableFilterState* filter_state,
                                duckdb::Vector& result) = 0;
  virtual uint32_t FilterEntries(duckdb::TableFilterState& filter_state,
                                 bool every_entry) = 0;
  virtual duckdb::idx_t DropRejected(std::span<uint32_t> counts) = 0;
  virtual duckdb::idx_t KeepAccepted(duckdb::TableFilterState& filter_state,
                                     std::span<duckdb::sel_t> entries) = 0;
  virtual void ReadEntries(std::span<const duckdb::sel_t> entries,
                           duckdb::idx_t wanted_of_block,
                           duckdb::Vector& result) = 0;
  virtual void FindEntries(std::span<const duckdb::string_t> sorted_keys,
                           uint32_t* entries) = 0;
};

}  // namespace irs::codecs
