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

#include <duckdb/common/types/selection_vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/storage/statistics/string_stats.hpp>
#include <string_view>
#include <utility>

#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.tpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::codecs::text {

template<typename Leaf>
struct PlainFetch final : SegmentScanState {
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

template<typename Leaf>
struct PlainScan final : SegmentScanState {
  using Fetch = PlainFetch<Leaf>;
  static constexpr Shape kShape = Shape::Plain;
  static constexpr ByteCodec kCodec = Leaf::kCodec;
  static constexpr bool kDecodesWhole = Sorted(kCodec);
  static constexpr bool kStoredSizes = Leaf::kStoredSizes;
  static constexpr auto kValidity = CompressionValidity::RequiresValidity;
  static constexpr uint64_t kWalkedPerRow = 4;

  PlainScan(const ColumnSegment& segment, duckdb::BufferHandle handle,
            const OutputSpec& output)
    : entries{segment, std::move(handle)},
      column{&segment},
      ascii{!duckdb::StringStats::CanContainUnicode(segment.stats)},
      args{output.args} {}

  Leaf& Opened() {
    entries.Open(*column);
    return *entries.leaf;
  }

  void EnsureDictionary() {
    Opened();
    entries.Allocate();
    entries.DecodeAll();
  }

  std::string_view Heap() const noexcept { return entries.Heap(); }

  void Decode(duckdb::Vector& result, idx_t result_offset, idx_t start,
              idx_t count) {
    entries.Allocate();
    Opened().DecodeInto(entries, result, result_offset,
                        static_cast<uint32_t>(start),
                        static_cast<uint32_t>(start + count));
  }

  template<ColumnOutput O, typename Visit>
  IRS_FORCE_INLINE void LeafLengths(uint32_t first, uint32_t end,
                                    Visit&& visit) {
    Opened();
    entries.template Lengths<O>(first, end, visit);
  }

  template<ColumnOutput O>
  void Lengths(idx_t start, idx_t count, int64_t* out) {
    LeafLengths<O>(
      static_cast<uint32_t>(start), static_cast<uint32_t>(start + count),
      [out, start](uint32_t e, uint64_t n)
        IRS_FORCE_INLINE { out[e - start] = static_cast<int64_t>(n); });
  }

  void ScanEmpties(duckdb::Vector& result, idx_t result_offset, idx_t start,
                   idx_t count) {
    auto* out =
      duckdb::FlatVector::GetDataMutable<int64_t>(result) + result_offset;
    entries.Empties(static_cast<uint32_t>(start),
                    static_cast<uint32_t>(start + count),
                    [out, start](uint32_t e, bool empty)
                      IRS_FORCE_INLINE { out[e - start] = !empty; });
  }

  void SelectEmpties(duckdb::Vector& result, idx_t result_offset, idx_t start,
                     const duckdb::SelectionVector& rows, idx_t count) {
    auto* out =
      duckdb::FlatVector::GetDataMutable<int64_t>(result) + result_offset;
    ForEachRun(rows, 0, count, Contiguous,
               [&](idx_t i, idx_t, idx_t first, idx_t end) IRS_FORCE_INLINE {
                 const auto from = static_cast<uint32_t>(start + first);
                 entries.Empties(
                   from, static_cast<uint32_t>(start + end),
                   [out, i, from](uint32_t e, bool empty) IRS_FORCE_INLINE {
                     out[i + (e - from)] = !empty;
                   });
               });
  }

  template<typename Visit>
  IRS_FORCE_INLINE void ForEachSelectedRun(idx_t start,
                                           const duckdb::SelectionVector& rows,
                                           idx_t count, Visit&& visit) {
    if constexpr (Leaf::kWalksGroups) {
      ForEachRun(
        rows, 0, count,
        [start](idx_t last, idx_t next) IRS_FORCE_INLINE {
          return (start + next) / kChainRestart * kChainRestart <=
                 start + last + 1;
        },
        visit);
    } else {
      ForEachRun(rows, 0, count, Contiguous, visit);
    }
  }

  bool WalksPastRows(idx_t start, const duckdb::SelectionVector& rows,
                     idx_t count) {
    if constexpr (Leaf::kWalksGroups) {
      uint64_t walked = 0;
      ForEachSelectedRun(
        start, rows, count,
        [&](idx_t, idx_t, idx_t first, idx_t end) IRS_FORCE_INLINE {
          walked +=
            start + end - (start + first) / kChainRestart * kChainRestart;
        });
      return walked > kWalkedPerRow * count;
    } else {
      return false;
    }
  }

  template<typename Write>
  IRS_FORCE_INLINE void Slices(duckdb::Vector& result, uint32_t first,
                               uint32_t end, Write&& write) {
    auto& heap = duckdb::StringVector::GetStringHeap(result);
    std::string_view last;
    string_t stored;
    bool fresh = false;
    PrefixSlices visitor{
      args, ascii, slice_want,
      [&](uint32_t e, std::string_view slice, bool same) IRS_FORCE_INLINE {
        if (!same) {
          last = slice;
          fresh = true;
        }
        write(e, [&] IRS_FORCE_INLINE {
          if (fresh) {
            stored = heap.AddBlob(last.data(), last.size());
            fresh = false;
          }
          return stored;
        });
      }};
    Opened();
    entries.ValuePrefixes(first, end, visitor);
  }

  void SliceInPlace(duckdb::Vector& result, idx_t result_offset, idx_t count) {
    auto* out =
      duckdb::FlatVector::GetDataMutable<string_t>(result) + result_offset;
    for (idx_t i = 0; i < count; ++i) {
      out[i] = SliceOf(out[i], args, ascii);
    }
  }

  template<ColumnOutput O>
  void ScanFlat(duckdb::Vector& result, idx_t result_offset, idx_t start,
                idx_t count) {
    if constexpr (O == ColumnOutput::Values) {
      Decode(result, result_offset, start, count);
    } else if constexpr (IsLength(O)) {
      Lengths<O>(
        start, count,
        duckdb::FlatVector::GetDataMutable<int64_t>(result) + result_offset);
    } else if constexpr (O == ColumnOutput::Substring &&
                         Leaf::kDecodesPrefixes) {
      auto* out =
        duckdb::FlatVector::GetDataMutable<string_t>(result) + result_offset;
      const auto from = static_cast<uint32_t>(start);
      Slices(result, from, from + static_cast<uint32_t>(count),
             [out, from](uint32_t e, auto slice)
               IRS_FORCE_INLINE { out[e - from] = slice(); });
    } else if constexpr (O == ColumnOutput::Substring) {
      Decode(result, result_offset, start, count);
      SliceInPlace(result, result_offset, count);
    } else {
      static_assert(false, "PlainScan::ScanFlat: unhandled ColumnOutput");
    }
  }

  template<ColumnOutput O>
  void ScanVector(duckdb::Vector& result, idx_t start, idx_t count) {
    ScanFlat<O>(result, 0, start, count);
  }

  void SelectValues(duckdb::Vector& result, idx_t result_offset, idx_t start,
                    idx_t span, const duckdb::SelectionVector& rows,
                    idx_t count) {
    const auto entry_at = [start, sel = rows](idx_t i) {
      return start + sel.get_index(i);
    };
    entries.Allocate();
    Opened().Select(entries, result, result_offset, count, entry_at,
                    static_cast<uint32_t>(start),
                    static_cast<uint32_t>(start + span));
  }

  template<ColumnOutput O>
  void Select(duckdb::Vector& result, idx_t result_offset, idx_t start,
              idx_t span, const duckdb::SelectionVector& rows, idx_t count,
              duckdb::ScanVectorType) {
    if constexpr (O == ColumnOutput::Values) {
      SelectValues(result, result_offset, start, span, rows, count);
    } else if constexpr (O == ColumnOutput::Utf8Length && Leaf::kWalksGroups) {
      auto& values = Scratch(selected, duckdb::LogicalType::VARCHAR);
      SelectValues(values, 0, start, span, rows, count);
      const auto* strings = duckdb::FlatVector::GetData<string_t>(values);
      auto* out =
        duckdb::FlatVector::GetDataMutable<int64_t>(result) + result_offset;
      for (idx_t i = 0; i < count; ++i) {
        out[i] = Output<ColumnOutput::Utf8Length>::Of(strings[i]);
      }
    } else if constexpr (IsLength(O)) {
      auto* out =
        duckdb::FlatVector::GetDataMutable<int64_t>(result) + result_offset;
      ForEachRun(rows, 0, count, Contiguous,
                 [&](idx_t i, idx_t, idx_t first, idx_t end) IRS_FORCE_INLINE {
                   const auto from = static_cast<uint32_t>(start + first);
                   LeafLengths<O>(
                     from, static_cast<uint32_t>(start + end),
                     [out, i, from](uint32_t e, uint64_t n) IRS_FORCE_INLINE {
                       out[i + (e - from)] = static_cast<int64_t>(n);
                     });
                 });
    } else if constexpr (O == ColumnOutput::Substring) {
      if constexpr (Leaf::kDecodesPrefixes) {
        if (!WalksPastRows(start, rows, count)) {
          auto* out = duckdb::FlatVector::GetDataMutable<string_t>(result) +
                      result_offset;
          ForEachSelectedRun(
            start, rows, count, [&](idx_t i, idx_t, idx_t first, idx_t end) {
              auto k = i;
              Slices(result, static_cast<uint32_t>(start + first),
                     static_cast<uint32_t>(start + end),
                     [&](uint32_t e, auto slice) IRS_FORCE_INLINE {
                       if (e == start + rows.get_index(k)) {
                         out[k++] = slice();
                       }
                     });
            });
          return;
        }
      }
      SelectValues(result, result_offset, start, span, rows, count);
      SliceInPlace(result, result_offset, count);
    } else {
      static_assert(false, "PlainScan::Select: unhandled ColumnOutput");
    }
  }

  EntryFrames<Shape::Plain, Leaf> entries;
  const ColumnSegment* column;
  bool ascii;
  OutputArgs args;
  uint64_t slice_want = 0;
  std::unique_ptr<VectorScratch> selected;
};

}  // namespace irs::codecs::text
