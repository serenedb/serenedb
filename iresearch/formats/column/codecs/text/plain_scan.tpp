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
  static constexpr auto kValidity = CompressionValidity::RequiresValidity;

  PlainScan(const ColumnSegment& segment, duckdb::BufferHandle handle,
            const OutputSpec& output)
    : entries{segment, std::move(handle)},
      ascii{Ascii(segment.stats)},
      args{output.args} {
    entries.Open(segment);
  }

  void EnsureDictionary() {
    entries.Allocate();
    entries.DecodeAll();
  }

  std::string_view Heap() const noexcept { return entries.Heap(); }

  void Decode(duckdb::Vector& result, idx_t result_offset, idx_t start,
              idx_t count) {
    entries.Allocate();
    entries.leaf->DecodeInto(entries, result, result_offset,
                             static_cast<uint32_t>(start),
                             static_cast<uint32_t>(start + count));
  }

  template<ColumnOutput O, typename Visit>
  IRS_FORCE_INLINE void LeafLengths(uint32_t first, uint32_t end,
                                    Visit&& visit) {
    if constexpr (O == ColumnOutput::OctetLength) {
      entries.leaf->ByteLengths(entries, first, end, visit);
    } else {
      entries.leaf->CharLengths(entries, first, end, visit);
    }
  }

  template<ColumnOutput O>
  void Lengths(idx_t start, idx_t count, int64_t* out) {
    LeafLengths<O>(
      static_cast<uint32_t>(start), static_cast<uint32_t>(start + count),
      [out, start](uint32_t e, uint64_t n)
        IRS_FORCE_INLINE { out[e - start] = static_cast<int64_t>(n); });
  }

  template<ColumnOutput O, typename Visit>
  void LengthsAt(idx_t start, const duckdb::SelectionVector& rows, idx_t count,
                 Visit&& visit) {
    for (idx_t i = 0; i < count;) {
      const auto first = rows.get_index(i);
      auto j = i + 1;
      while (j < count && rows.get_index(j) == first + (j - i)) {
        ++j;
      }
      const auto from = static_cast<uint32_t>(start + first);
      LeafLengths<O>(
        from, from + static_cast<uint32_t>(j - i),
        [&, i, first, from](uint32_t e, uint64_t n)
          IRS_FORCE_INLINE { visit(i + (e - from), first + (e - from), n); });
      i = j;
    }
  }

  static constexpr bool kPrefixes = kDecodesPrefixes<Shape::Plain, Leaf>;

  template<typename Write>
  IRS_FORCE_INLINE void Slices(duckdb::Vector& result, uint32_t first,
                               uint32_t end, Write&& write) {
    auto& arena = duckdb::StringVector::GetStringAllocator(result);
    string_t slice;
    entries.leaf->ValuePrefixes(
      entries, first, end, SlicedBytes(args, ascii),
      [&](uint32_t e, std::string_view value, bool same) IRS_FORCE_INLINE {
        if (!same || e == first) {
          slice = StoreString(arena, Slice(value, args, ascii));
        }
        write(e, slice);
      });
  }

  void SliceInPlace(duckdb::Vector& result, idx_t result_offset, idx_t count) {
    auto* out =
      duckdb::FlatVector::GetDataMutable<string_t>(result) + result_offset;
    for (idx_t i = 0; i < count; ++i) {
      out[i] = SliceOf(out[i], args, ascii);
    }
  }

  template<ColumnOutput O>
  void ScanFlat(ColumnScanState&, duckdb::Vector& result, idx_t result_offset,
                idx_t start, idx_t count) {
    if constexpr (O == ColumnOutput::Values) {
      Decode(result, result_offset, start, count);
    } else if constexpr (kLengthOutput<O>) {
      Lengths<O>(
        start, count,
        duckdb::FlatVector::GetDataMutable<int64_t>(result) + result_offset);
    } else if constexpr (O == ColumnOutput::Substring && kPrefixes) {
      auto* out =
        duckdb::FlatVector::GetDataMutable<string_t>(result) + result_offset;
      const auto from = static_cast<uint32_t>(start);
      Slices(result, from, from + static_cast<uint32_t>(count),
             [out, from](uint32_t e, string_t slice)
               IRS_FORCE_INLINE { out[e - from] = slice; });
    } else if constexpr (O == ColumnOutput::Substring) {
      Decode(result, result_offset, start, count);
      SliceInPlace(result, result_offset, count);
    } else {
      static_assert(false, "PlainScan::ScanFlat: unhandled ColumnOutput");
    }
  }

  template<ColumnOutput O>
  void ScanVector(ColumnScanState& state, duckdb::Vector& result, idx_t start,
                  idx_t count) {
    ScanFlat<O>(state, result, 0, start, count);
  }

  void SelectValues(duckdb::Vector& result, idx_t result_offset, idx_t start,
                    idx_t span, const duckdb::SelectionVector& rows,
                    idx_t count) {
    const auto entry_at = [start, sel = rows](idx_t i) {
      return start + sel.get_index(i);
    };
    entries.Allocate();
    entries.leaf->Select(entries, result, result_offset, count, entry_at,
                         static_cast<uint32_t>(start),
                         static_cast<uint32_t>(start + span));
  }

  template<ColumnOutput O>
  void Select(ColumnScanState&, duckdb::Vector& result, idx_t result_offset,
              idx_t start, idx_t span, const duckdb::SelectionVector& rows,
              idx_t count, duckdb::ScanVectorType) {
    if constexpr (O == ColumnOutput::Values) {
      SelectValues(result, result_offset, start, span, rows, count);
    } else if constexpr (kLengthOutput<O>) {
      auto* out =
        duckdb::FlatVector::GetDataMutable<int64_t>(result) + result_offset;
      LengthsAt<O>(start, rows, count,
                   [out](idx_t i, idx_t, uint64_t n)
                     IRS_FORCE_INLINE { out[i] = static_cast<int64_t>(n); });
    } else if constexpr (O == ColumnOutput::Substring && !kPrefixes) {
      SelectValues(result, result_offset, start, span, rows, count);
      SliceInPlace(result, result_offset, count);
    } else if constexpr (O == ColumnOutput::Substring) {
      auto* out =
        duckdb::FlatVector::GetDataMutable<string_t>(result) + result_offset;
      for (idx_t i = 0; i < count;) {
        const auto first = rows.get_index(i);
        auto j = i + 1;
        while (j < count && rows.get_index(j) == first + (j - i)) {
          ++j;
        }
        const auto from = static_cast<uint32_t>(start + first);
        Slices(result, from, from + static_cast<uint32_t>(j - i),
               [at = out + i, from](uint32_t e, string_t slice)
                 IRS_FORCE_INLINE { at[e - from] = slice; });
        i = j;
      }
    } else {
      static_assert(false, "PlainScan::Select: unhandled ColumnOutput");
    }
  }

  EntryFrames<Shape::Plain, Leaf> entries;
  bool ascii;
  OutputArgs args;
};

}  // namespace irs::codecs::text
