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

#include <array>
#include <cstddef>
#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/scan_type.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::codecs {

enum class Kind : uint8_t {
  Constant,
  Plain,
  Numbers,
  Texts,
  Nulls,
};

struct ReadFunctions;

struct SegmentScanState {
  virtual ~SegmentScanState() = default;
};

struct SharedScanState {
  uint64_t cache_id = 0;
  uint64_t offset = 0;
  uint64_t size = 0;
  std::shared_ptr<const SegmentScanState> opened;
};

struct PinnedPart {
  encoding::PartCursor Cursor() const {
    std::span<const byte_type> there;
    if (source.IsValid()) {
      there = {source.Ptr(), source_size};
    }
    return encoding::PartCursor{{own.Ptr(), own_size}, there};
  }

  duckdb::BufferHandle own;
  duckdb::BufferHandle source;
  uint64_t own_size = 0;
  uint64_t source_size = 0;
};

struct ColumnSegment {
  duckdb::BufferHandle Pin() const;
  PinnedPart PinPart() const;

  const ReadFunctions& function;
  const duckdb::LogicalType& type;
  const duckdb::BaseStatistics& stats;
  ReadContext& ctx;
  ScanColumn column;
  std::shared_ptr<duckdb::BlockHandle> block;
  std::shared_ptr<duckdb::BlockHandle> source;
  ReadContext::CacheSlot cache_slot;
  uint64_t count = 0;
  uint64_t size = 0;
  Kind kind = Kind::Constant;
  encoding::ValueList list;
  bool lists_source = false;
  uint64_t shared_offset = 0;
  uint64_t shared_size = 0;
  uint64_t source_size = 0;
  SharedScanState* shared_state = nullptr;
};

struct ColumnScanState {
  uint64_t GetPositionInSegment() const noexcept { return offset_in_column; }

  std::unique_ptr<SegmentScanState> scan_state;
  std::vector<std::unique_ptr<SegmentScanState>> previous_states;
  uint64_t offset_in_column = 0;
  uint64_t rows_read = 0;
  uint64_t rows_expected = 0;
  bool dynamic_filter = false;
  bool filter_only = false;
  bool any_order = false;
};

struct ColumnFetchState {
  template<typename T, typename Create>
  IRS_FORCE_INLINE T& GetOrCreateSegmentState(Create&& create) {
    if (!segment_state) {
      segment_state = create();
    }
    return utils::downCast<T>(*segment_state);
  }

  std::unique_ptr<SegmentScanState> segment_state;
};

struct DistinctScan {
  duckdb::idx_t values = 0;
  uint64_t rows = 0;
  bool filtered = false;
};

struct ReadFunctions {
  std::unique_ptr<SegmentScanState> (*init_scan)(const ColumnSegment& segment);
  void (*scan)(const ColumnSegment& segment, ColumnScanState& state,
               duckdb::idx_t scan_count, duckdb::Vector& result,
               duckdb::idx_t result_offset, duckdb::ScanVectorType scan_type);
  void (*select)(const ColumnSegment& segment, ColumnScanState& state,
                 duckdb::idx_t vector_count, duckdb::Vector& result,
                 duckdb::idx_t result_offset,
                 const duckdb::SelectionVector& sel, duckdb::idx_t sel_count,
                 duckdb::ScanVectorType scan_type);
  void (*filter)(const ColumnSegment& segment, ColumnScanState& state,
                 duckdb::idx_t vector_count, duckdb::Vector& result,
                 duckdb::SelectionVector& sel, duckdb::idx_t& sel_count,
                 duckdb::TableFilterState& filter_state) = nullptr;
  void (*scan_nulls)(const ColumnSegment& segment, ColumnScanState& state,
                     duckdb::idx_t count, duckdb::Vector& result);
  void (*fetch_rows)(const ColumnSegment& segment, ColumnFetchState& state,
                     const duckdb::idx_t* rows, duckdb::idx_t count,
                     duckdb::Vector& result,
                     const duckdb::SelectionVector& result_sel,
                     duckdb::idx_t result_offset);
  void (*describe)(const ColumnSegment& segment, std::string& out) = nullptr;
  std::unique_ptr<SegmentScanState> (*open_list)(const ColumnSegment& segment) =
    nullptr;
  DistinctScan (*list_values)(const ColumnSegment& segment,
                              SegmentScanState& list, duckdb::idx_t most,
                              duckdb::TableFilterState* filter_state,
                              duckdb::Vector& result) = nullptr;
  uint64_t (*mark_changes)(const ColumnSegment& segment, ColumnScanState& state,
                           uint32_t rows, uint64_t* changes) = nullptr;
  uint64_t (*repeat_runs)(const ColumnSegment& segment, ColumnScanState& state,
                          const uint64_t* changes, duckdb::idx_t count,
                          duckdb::Vector& result,
                          duckdb::idx_t result_offset) = nullptr;
  bool (*count)(const ColumnSegment& segment, ColumnScanState& state,
                uint64_t rows, duckdb::TableFilterState& filter_state,
                uint64_t& passing) = nullptr;
  uint64_t (*next_live)(const ColumnSegment& segment, ColumnScanState& state,
                        duckdb::TableFilterState& filter_state) = nullptr;
  bool repeats_entries = false;
  bool reads_front = false;
  bool filters_only_selected = false;
};

using ReadTables =
  std::array<const ReadFunctions*, magic_enum::enum_count<ColumnOutput>()>;

template<typename TableOf>
consteval ReadTables TablesOf(TableOf table_of) {
  return [&]<size_t... I>(std::index_sequence<I...>) {
    return ReadTables{
      table_of.template operator()<static_cast<ColumnOutput>(I)>()...};
  }(std::make_index_sequence<std::tuple_size_v<ReadTables>>{});
}

template<const ReadFunctions& kFunctions>
consteval ReadTables OnlyValues() {
  return {&kFunctions};
}

struct Codec {
  const ReadFunctions& Functions(ColumnOutput output) const noexcept {
    const auto* const functions = tables[std::to_underlying(output)];
    SDB_ASSERT(functions);
    return *functions;
  }

  Kind kind;
  ReadTables tables;
};

const Codec* GetCodec(Kind kind, duckdb::PhysicalType physical) noexcept;

[[noreturn]] void ThrowCorrupted(std::string_view part, std::string_view what);

duckdb::idx_t FilterRows(duckdb::SelectionVector& sel, duckdb::Vector& values,
                         duckdb::TableFilterState& filter_state,
                         duckdb::idx_t count, duckdb::idx_t& sel_count);

}  // namespace irs::codecs
