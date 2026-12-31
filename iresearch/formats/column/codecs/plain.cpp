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

#include <cstring>
#include <memory>
#include <utility>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/numeric_axis.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs::codecs {
namespace {

using duckdb::idx_t;

struct PlainScan final : SegmentScanState {
  PlainScan(const ColumnSegment& segment, size_t width)
    : part{segment.PinPart()} {
    auto in = part.Cursor();
    if (part.source.IsValid()) {
      in = in.Source();
    }
    values = in.Take(segment.count * width);
    if (!in.AtEnd()) {
      nulls.Open(NullsIn::RowSet, nullptr, in, segment.count);
      in.CheckEnd();
    }
  }

  template<typename T>
  const T* Values() const noexcept {
    return reinterpret_cast<const T*>(values);
  }

  PinnedPart part;
  const byte_type* values;
  RowNulls nulls;
};

template<typename T>
std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment) {
  return std::make_unique<PlainScan>(segment, sizeof(T));
}

template<typename T>
void Scan(const ColumnSegment&, ColumnScanState& state, idx_t count,
          duckdb::Vector& result, idx_t offset,
          duckdb::ScanVectorType scan_type) {
  auto& scan = utils::downCast<PlainScan>(*state.scan_state);
  const uint64_t first = state.GetPositionInSegment();
  const auto* const from = scan.Values<T>() + first;
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  if (scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR) {
    duckdb::FlatVector::SetData(
      result, reinterpret_cast<duckdb::data_ptr_t>(const_cast<T*>(from)),
      duckdb::count_t(count));
  } else {
    std::memcpy(duckdb::FlatVector::GetDataMutable<T>(result) + offset, from,
                count * sizeof(T));
  }
  scan.nulls.ReadValidity(first, count, result, offset);
}

template<typename RowOf, typename ToOf>
void PutNulls(RowNulls& nulls, idx_t count, duckdb::Vector& result,
              RowOf&& row_of, ToOf&& to_of) {
  if (!nulls.Any()) {
    return;
  }
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  for (idx_t i = 0; i < count; ++i) {
    if (nulls.IsNull(row_of(i))) {
      validity.SetInvalid(to_of(i));
    }
  }
}

template<typename T>
void Select(const ColumnSegment&, ColumnScanState& state, idx_t,
            duckdb::Vector& result, idx_t offset,
            const duckdb::SelectionVector& sel, idx_t sel_count,
            duckdb::ScanVectorType) {
  auto& scan = utils::downCast<PlainScan>(*state.scan_state);
  const uint64_t first = state.GetPositionInSegment();
  const auto* const from = scan.Values<T>() + first;
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* const out = duckdb::FlatVector::GetDataMutable<T>(result) + offset;
  for (idx_t i = 0; i < sel_count; ++i) {
    out[i] = from[sel.get_index(i)];
  }
  PutNulls(
    scan.nulls, sel_count, result,
    [&](idx_t i) { return first + sel.get_index(i); },
    [&](idx_t i) { return offset + i; });
}

void ScanNulls(const ColumnSegment&, ColumnScanState& state, idx_t count,
               duckdb::Vector& result) {
  utils::downCast<PlainScan>(*state.scan_state)
    .nulls.ReadValidity(state.GetPositionInSegment(), count, result, 0);
}

template<typename T>
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t* rows, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t offset) {
  auto& scan = state.GetOrCreateSegmentState<PlainScan>(
    [&] { return InitScan<T>(segment); });
  const auto* const from = scan.template Values<T>();
  auto* const out = duckdb::FlatVector::GetDataMutable<T>(result) + offset;
  for (idx_t i = 0; i < count; ++i) {
    out[result_sel.get_index(i)] = from[rows[i]];
  }
  PutNulls(
    scan.nulls, count, result, [&](idx_t i) { return rows[i]; },
    [&](idx_t i) { return offset + result_sel.get_index(i); });
}

template<typename T>
constexpr ReadFunctions kRead{
  .init_scan = InitScan<T>,
  .scan = Scan<T>,
  .select = Select<T>,
  .scan_nulls = ScanNulls,
  .fetch_rows = FetchRows<T>,
};

template<typename T>
constexpr Codec kCodec{
  .kind = Kind::Plain,
  .tables = OnlyValues<kRead<T>>(),
};

}  // namespace

const Codec* PlainCodec(duckdb::PhysicalType physical) noexcept {
  return Resolve<NumericAxis>(
    physical, []<typename T> -> const Codec* { return &kCodec<T>; });
}

}  // namespace irs::codecs
