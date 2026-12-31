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

#include <atomic>
#include <cstdint>

#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/dml/row_id_deduplicator.hpp"

namespace sdb::connector {

class RowPositionDeduplicator {
 public:
  explicit RowPositionDeduplicator(std::span<const irs::SegmentView> view);
  ~RowPositionDeduplicator();

  RowPositionDeduplicator(const RowPositionDeduplicator&) = delete;
  RowPositionDeduplicator& operator=(const RowPositionDeduplicator&) = delete;

  duckdb::idx_t Register(duckdb::DataChunk& chunk, duckdb::idx_t rowid);
  void Register(uint32_t segment, irs::doc_id_t doc);

  irs::DocRemovalBuilder Positions() &&;

 private:
  using Bitset = irs::DocumentMaskBuilder::Bitset;

  uint64_t* WordsOf(uint32_t segment, irs::doc_id_t doc);

  uint32_t _segments;
  irs::TrackedArray<uint32_t> _first_page;
  irs::TrackedArray<std::atomic<Bitset*>> _pages;
};

class RowPositionSet final : public duckdb::RowIdSet {
 public:
  explicit RowPositionSet(std::span<const irs::SegmentView> view)
    : _rows{view} {}

  duckdb::idx_t Register(duckdb::DataChunk& input,
                         duckdb::idx_t row_id_start) final {
    return _rows.Register(input, row_id_start);
  }

 private:
  RowPositionDeduplicator _rows;
};

}  // namespace sdb::connector
