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

#include <algorithm>
#include <array>
#include <duckdb/common/types/selection_vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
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

  PlainScan(const ColumnSegment& segment, duckdb::BufferHandle handle)
    : entries{segment, std::move(handle), true}, ascii{Ascii(segment.stats)} {}

  void EnsureDictionary() { entries.DecodeAll(); }

  std::string_view Heap() const noexcept { return entries.Heap(); }

  void Decode(duckdb::Vector& result, idx_t result_offset, idx_t start,
              idx_t count) {
    entries.leaf->DecodeInto(entries, result, result_offset,
                             static_cast<uint32_t>(start),
                             static_cast<uint32_t>(start + count));
  }

  void ScanFlat(ColumnScanState& state, duckdb::Vector& result,
                idx_t result_offset, idx_t start, idx_t count) {
    const auto* expression = state.expression;
    if (!expression) {
      Decode(result, result_offset, start, count);
    } else if (DecodeFree(kCodec, expression->Length(), ascii)) {
      entries.length_reader.Read(
        start, count,
        duckdb::FlatVector::GetDataMutable<int64_t>(result) + result_offset);
    } else {
      EvaluateDecoded(
        *expression, state.values, entries.type, count,
        [result_offset](idx_t i) { return result_offset + i; }, result,
        [&](duckdb::Vector& values) {
          Decode(values, result_offset, start, count);
        });
    }
  }

  void ScanVector(ColumnScanState& state, duckdb::Vector& result, idx_t start,
                  idx_t count) {
    ScanFlat(state, result, 0, start, count);
  }

  void SelectValues(duckdb::Vector& result, idx_t result_offset, idx_t start,
                    idx_t span, const duckdb::SelectionVector& rows,
                    idx_t count) {
    const auto entry_at = [start, sel = rows](idx_t i) {
      return start + sel.get_index(i);
    };
    entries.leaf->Select(entries, result, result_offset, count, entry_at,
                         static_cast<uint32_t>(start),
                         static_cast<uint32_t>(start + span));
  }

  void Select(ColumnScanState& state, duckdb::Vector& result,
              idx_t result_offset, idx_t start, idx_t span,
              const duckdb::SelectionVector& rows, idx_t count,
              duckdb::ScanVectorType) {
    const auto* expression = state.expression;
    if (!expression) {
      SelectValues(result, result_offset, start, span, rows, count);
    } else if (DecodeFree(kCodec, expression->Length(), ascii)) {
      auto* out =
        duckdb::FlatVector::GetDataMutable<int64_t>(result) + result_offset;
      for (idx_t i = 0; i < count; ++i) {
        out[i] = entries.length_reader.At(start + rows.get_index(i));
      }
    } else {
      EvaluateDecoded(
        *expression, state.values, entries.type, count,
        [result_offset](idx_t i) { return result_offset + i; }, result,
        [&](duckdb::Vector& values) {
          SelectValues(values, result_offset, start, span, rows, count);
        });
    }
  }

  void Filter(ColumnScanState& state, duckdb::Vector& result, idx_t start,
              idx_t span, duckdb::SelectionVector& sel, idx_t& sel_count,
              const duckdb::TableFilter& filter,
              duckdb::TableFilterState& filter_state) {
    const auto* expression = state.expression;
    const auto survivor = [&](idx_t i) { return sel.get_index(i); };
    const auto cmp =
      LengthComparisonOf(*filter.Cast<duckdb::ExpressionFilter>().expr);
    if (!cmp || !DecodeFree(kCodec, cmp->length, ascii)) {
      auto& values = ValuesFor(state, entries.type, result);
      Decode(values, 0, start, span);
      sel_count =
        FilterValues(state, values, sel, sel_count, filter_state, span, result);
      return;
    }
    const auto keep = [&](const auto* lengths) {
      idx_t kept = 0;
      cmp->Resolve([&](auto pass) IRS_FORCE_INLINE {
        for (idx_t i = 0; i < sel_count; ++i) {
          const auto row = sel.get_index(i);
          sel.set_index(kept, row);
          kept += pass(static_cast<int64_t>(lengths[row]));
        }
      });
      sel_count = kept;
    };
    if (expression && DecodeFree(kCodec, expression->Length(), ascii)) {
      auto* out = duckdb::FlatVector::GetDataMutable<int64_t>(result);
      entries.length_reader.Read(start, span, out);
      keep(out);
      return;
    }
    std::array<uint32_t, STANDARD_VECTOR_SIZE> lengths;
    entries.length_reader.Read(start, span, lengths.data());
    keep(lengths.data());
    if (sel_count == 0) {
      return;
    }
    if (!expression) {
      Decode(result, 0, start, span);
      return;
    }
    EvaluateDecoded(
      *expression, state.values, entries.type, sel_count, survivor, result,
      [&](duckdb::Vector& values) { Decode(values, 0, start, span); });
  }

  EntryFrames<Shape::Plain, Leaf> entries;
  bool ascii;
};

}  // namespace irs::codecs::text
