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

#include <absl/algorithm/container.h>

#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <utility>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.hpp"
#include "iresearch/formats/column/codecs/text/string_scan_impl.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::codecs::text {

template<typename Leaf>
struct PlainFetch final : SegmentScanState {
  static constexpr Shape kShape = Shape::Plain;

  void Reset(const ColumnSegment&) noexcept {}

  void Read(data_ptr_t, const idx_t* rows, idx_t count, duckdb::Vector&,
            const duckdb::SelectionVector& sel, idx_t offset) {
    auto& order = frames.order;
    order.resize(count);
    auto* out = order.data();
    for (idx_t i = 0; i < count; ++i) {
      SDB_ENSURE(rows[i] < frames.header.row_count,
                 "col codec: row out of range");
      out[i] = {.entry = static_cast<uint32_t>(rows[i]),
                .at = offset + sel.get_index(i)};
    }
  }

  IRS_FORCE_INLINE uint32_t ReadOne(data_ptr_t, idx_t row) const {
    SDB_ENSURE(row < frames.header.row_count, "col codec: row out of range");
    return static_cast<uint32_t>(row);
  }

  bool PlanBatch(const_data_ptr_t) {
    absl::c_reverse(frames.order);
    return false;
  }

  bool Whole() const noexcept {
    return frames.leaf.Walked() >= frames.header.entry_count;
  }

  FetchFrames<Leaf> frames;
};

template<typename LeafT>
struct PlainScan final : SegmentScanState {
  using Leaf = LeafT;
  using Fetch = PlainFetch<Leaf>;
  using Entries = PlainScan;
  static constexpr Shape kShape = Shape::Plain;
  static constexpr ByteCodec kCodec = Leaf::kCodec;
  static constexpr bool kFilters = false;
  static constexpr bool kDecodesWhole = Sorted(kCodec);
  static constexpr auto kValidity = CompressionValidity::RequiresValidity;

  PlainScan(const ColumnSegment& segment, duckdb::BufferHandle handle)
    : entries{segment, std::move(handle)} {}

  void EnsureDictionary() {
    entries.Allocate();
    entries.DecodeAll();
  }

  void ScanFlat(const ColumnScanState& state, duckdb::Vector& result,
                idx_t result_offset, idx_t count) {
    const auto start = state.GetPositionInSegment();
    entries.Allocate();
    if (entries.streams) {
      Stream(result, result_offset, start, count);
      return;
    }
    entries.leaf->DecodeInto(entries, result, result_offset,
                             static_cast<uint32_t>(start),
                             static_cast<uint32_t>(start + count));
  }

  void ScanVector(const ColumnScanState& state, duckdb::Vector& result,
                  idx_t count) {
    ScanFlat(state, result, 0, count);
  }

  void Select(const ColumnScanState& state, duckdb::Vector& result,
              idx_t result_offset, idx_t span,
              const duckdb::SelectionVector& rows, idx_t count,
              duckdb::ScanVectorType) {
    SDB_ASSERT(!entries.streams);
    const auto start = state.GetPositionInSegment();
    entries.Allocate();
    entries.leaf->Select(
      entries, result, result_offset, count,
      SelectedEntries{static_cast<uint32_t>(start),
                      static_cast<uint32_t>(start + span), rows.data()});
  }

  void Stream(duckdb::Vector& result, idx_t result_offset, idx_t start,
              idx_t count) {
    auto writer =
      duckdb::FlatVector::Writer<string_t>(result, count, result_offset);
    const auto stop = static_cast<uint32_t>(start + count);
    for (auto e = static_cast<uint32_t>(start); e < stop;) {
      if (frame == kNoFrame || e < entries.frames[frame].first_entry ||
          e >= entries.FrameEnd(frame)) {
        Open(entries.FrameOf(e));
      }
      ReferenceFrame(link, bytes, result);
      const auto first_entry = entries.frames[frame].first_entry;
      const auto end = std::min(stop, entries.FrameEnd(frame));
      const char* data = bytes->data.get();
      for (; e < end; ++e) {
        const auto k = e - first_entry;
        const uint32_t from = k == 0 ? 0 : ends[k - 1];
        writer.WriteStringRef(string_t{data + from, ends[k] - from});
      }
    }
  }

  void Open(uint32_t f) {
    ends.resize(entries.FrameEnd(f) - entries.frames[f].first_entry);
    auto out = std::make_shared<FrameBytes>(entries.frames[f].raw_len);
    entries.leaf->Stream(entries, f, out->data.get(), ends.data());
    bytes = std::move(out);
    frame = f;
  }

  EntryFrames<Shape::Plain, Leaf> entries;
  uint32_t frame = kNoFrame;
  std::shared_ptr<const FrameBytes> bytes;
  ScratchVector<uint32_t> ends;
  FrameLink link;
};

template<typename Leaf, ColumnOutput O, typename Entry>
void DeriveRows(const ColumnSegment& segment, ColumnScanState& state,
                idx_t count, Entry entry_at, duckdb::Vector& result, idx_t at) {
  utils::downCast<PlainScan<Leaf>>(*state.scan_state)
    .entries.template Derive<O>(
      count, entry_at, segment.column.Args(), result,
      duckdb::FlatVector::GetDataMutable<OutputValue<O>>(result) + at);
}

template<typename Leaf, ColumnOutput O>
bool ReadsWholeStrings(const ColumnSegment& segment, ColumnScanState& state) {
  if constexpr (kMeasuresCodes<Leaf> && O == ColumnOutput::Substring) {
    const auto& scan = utils::downCast<PlainScan<Leaf>>(*state.scan_state);
    return !HeadsSave(scan.entries.header, segment.column);
  }
  return false;
}

template<typename Leaf, ColumnOutput O>
void ScanOutput(const ColumnSegment& segment, ColumnScanState& state,
                idx_t count, duckdb::Vector& result, idx_t at,
                duckdb::ScanVectorType type) {
  if (ReadsWholeStrings<Leaf, O>(segment, state)) {
    kCommonOutput<PlainScan<Leaf>, O>.scan(segment, state, count, result, at,
                                           type);
    return;
  }
  const auto start = static_cast<uint32_t>(state.GetPositionInSegment());
  DeriveRows<Leaf, O>(segment, state, count, EntryRun{start}, result, at);
}

template<typename Leaf, ColumnOutput O>
void SelectOutput(const ColumnSegment& segment, ColumnScanState& state,
                  idx_t span, duckdb::Vector& result, idx_t at,
                  const duckdb::SelectionVector& rows, idx_t count,
                  duckdb::ScanVectorType type) {
  if (ReadsWholeStrings<Leaf, O>(segment, state)) {
    kCommonOutput<PlainScan<Leaf>, O>.select(segment, state, span, result, at,
                                             rows, count, type);
    return;
  }
  const auto start = static_cast<uint32_t>(state.GetPositionInSegment());
  const auto end = start + static_cast<uint32_t>(span);
  DeriveRows<Leaf, O>(segment, state, count,
                      SelectedEntries{start, end, rows.data()}, result, at);
}

template<typename Leaf, ColumnOutput O>
inline constexpr DecompressionFunction kPlainOutput = [] consteval {
  auto f = kCommonOutput<PlainScan<Leaf>, O>;
  if constexpr (kMeasuresCodes<Leaf> || O != ColumnOutput::Substring) {
    f.scan = ScanOutput<Leaf, O>;
  }
  f.select = SelectOutput<Leaf, O>;
  return f;
}();

template<typename Leaf>
inline constexpr OutputFunctions kStringOutputs<PlainScan<Leaf>> =
  TablesOf([]<ColumnOutput O>() { return &kPlainOutput<Leaf, O>; });

}  // namespace irs::codecs::text
