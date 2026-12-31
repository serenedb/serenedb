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

#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs::codecs {
namespace {

using duckdb::idx_t;
using encoding::kBlockRows;

struct NullsScan final : SegmentScanState {
  explicit NullsScan(const ColumnSegment& segment) : every{segment.size == 0} {
    if (!every) {
      bytes = segment.PinPart();
      auto in = bytes.Cursor();
      nulls.Open(NullsIn::RowSet, nullptr, in, segment.count);
      bytes.CheckEnd(in);
    }
  }

  bool Valid(uint64_t row) {
    const auto* const valid = nulls.Valid(row / kBlockRows);
    return !valid || (valid[row % kBlockRows / 64] >> row % 64 & 1) != 0;
  }

  PinnedPart bytes;
  RowNulls nulls;
  bool every;
};

std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment) {
  if (!segment.stats.CanHaveNull()) {
    return nullptr;
  }
  return std::make_unique<NullsScan>(segment);
}

void SetNulls(duckdb::Vector& result, idx_t offset, idx_t count,
              duckdb::ScanVectorType scan_type) {
  if (scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR &&
      (result.GetType().InternalType() == duckdb::PhysicalType::STRUCT ||
       result.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR)) {
    duckdb::ConstantVector::SetNull(result, duckdb::count_t(count));
    return;
  }
  result.Flatten();
  duckdb::FlatVector::ValidityMutable(result).SetInvalidRange(offset,
                                                              offset + count);
}

void Scan(const ColumnSegment&, ColumnScanState& state, idx_t count,
          duckdb::Vector& result, idx_t offset,
          duckdb::ScanVectorType scan_type) {
  if (!state.scan_state) {
    return;
  }
  auto& scan = utils::downCast<NullsScan>(*state.scan_state);
  if (scan.every) {
    SetNulls(result, offset, count, scan_type);
    return;
  }
  if (scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR) {
    result.Flatten();
  }
  scan.nulls.ReadValidity(state.GetPositionInSegment(), count, result, offset);
}

void Select(const ColumnSegment&, ColumnScanState& state, idx_t,
            duckdb::Vector& result, idx_t offset,
            const duckdb::SelectionVector& sel, idx_t sel_count,
            duckdb::ScanVectorType scan_type) {
  if (!state.scan_state) {
    return;
  }
  auto& scan = utils::downCast<NullsScan>(*state.scan_state);
  if (scan.every) {
    SetNulls(result, offset, sel_count, scan_type);
    return;
  }
  result.Flatten();
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  const uint64_t first = state.GetPositionInSegment();
  for (idx_t i = 0; i < sel_count; ++i) {
    if (!scan.Valid(first + sel.get_index(i))) {
      validity.SetInvalid(offset + i);
    }
  }
}

void ScanNulls(const ColumnSegment& segment, ColumnScanState& state,
               idx_t count, duckdb::Vector& result) {
  Scan(segment, state, count, result, 0,
       duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
}

void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t* rows, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t offset) {
  if (!segment.stats.CanHaveNull()) {
    return;
  }
  auto& scan =
    state.GetOrCreateSegmentState<NullsScan>([&] { return InitScan(segment); });
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  for (idx_t i = 0; i < count; ++i) {
    if (scan.every || !scan.Valid(rows[i])) {
      validity.SetInvalid(offset + result_sel.get_index(i));
    }
  }
}

constexpr ReadFunctions kRead{
  .init_scan = InitScan,
  .scan = Scan,
  .select = Select,
  .scan_nulls = ScanNulls,
  .fetch_rows = FetchRows,
};

constexpr Codec kCodec{
  .kind = Kind::Nulls,
  .tables = OnlyValues<kRead>(),
};

}  // namespace

const Codec* NullsCodec(duckdb::PhysicalType physical) noexcept {
  return physical == duckdb::PhysicalType::BIT ? &kCodec : nullptr;
}

WrittenPart WriteNulls(const duckdb::LogicalType& type, const WriteRows& rows,
                       Encoder& encoder) {
  std::vector<uint32_t> nulls;
  uint32_t row = 0;
  for (const auto& chunk : rows.chunks) {
    const auto& validity = duckdb::FlatVector::Validity(chunk.data);
    const auto count = chunk.data.size();
    if (!validity.CheckAllValid(count)) {
      for (idx_t i = 0; i < count; ++i) {
        if (!validity.RowIsValidUnsafe(i)) {
          nulls.push_back(row + static_cast<uint32_t>(i));
        }
      }
    }
    row += static_cast<uint32_t>(count);
  }
  if (!nulls.empty() && nulls.size() != row) {
    encoding::WriteRowSet(nulls, row, encoder.bytes);
  }
  WrittenPart written{Kind::Nulls,
                      duckdb::BaseStatistics::CreateEmpty(type)};
  written.stats.AddCounts(nulls.size(), row - nulls.size());
  return written;
}

}  // namespace irs::codecs
