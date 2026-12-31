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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/numeric_axis.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/writer.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/string.hpp"

namespace irs::codecs {
namespace {

using duckdb::idx_t;

template<typename T>
inline constexpr bool kStored = std::is_same_v<T, duckdb::string_t>;

template<typename T>
inline constexpr bool kOnlyNull = std::is_same_v<T, duckdb::interval_t>;

struct Scanned final : SegmentScanState {
  duckdb::BufferHandle bytes;
  bool filtered = false;
  bool accepted = false;
};

std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment) {
  auto scanned = std::make_unique<Scanned>();
  if (segment.size != 0) {
    scanned->bytes = segment.Pin();
  }
  return scanned;
}

const duckdb::BufferHandle* Bytes(ColumnScanState& state) noexcept {
  const auto& bytes = utils::downCast<Scanned>(*state.scan_state).bytes;
  return bytes.IsValid() ? &bytes : nullptr;
}

duckdb::string_t StoredValue(const ColumnSegment& segment,
                             const duckdb::BufferHandle* bytes) {
  if (!bytes) {
    return {};
  }
  return {duckdb::const_char_ptr_cast(bytes->Ptr()),
          static_cast<uint32_t>(segment.size)};
}

template<typename V>
V Owned(V value, duckdb::Vector& result) {
  if constexpr (kStored<V>) {
    if (!value.IsInlined()) {
      return duckdb::StringVector::CopyBlob(result, value);
    }
  }
  return value;
}

template<typename T, typename F>
void WithValue(const ColumnSegment& segment, const duckdb::BufferHandle* bytes,
               duckdb::Vector& result, F&& f) {
  if constexpr (kStored<T>) {
    Resolve(segment.column.Output(), [&]<ColumnOutput O> {
      f(Owned(OutputOf<O>(StoredValue(segment, bytes), segment.column.Args()),
              result));
    });
  } else if constexpr (kOnlyNull<T>) {
    SDB_UNREACHABLE();
  } else {
    f(duckdb::NumericStats::GetMinUnsafe<T>(segment.stats));
  }
}

template<typename T>
void Scan(const ColumnSegment& segment, ColumnScanState& state,
          idx_t scan_count, duckdb::Vector& result, idx_t result_offset,
          duckdb::ScanVectorType scan_type) {
  if (!segment.stats.CanHaveNoNull()) {
    if (scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR) {
      duckdb::ConstantVector::SetNull(result, duckdb::count_t(scan_count));
    } else {
      duckdb::FlatVector::ValidityMutable(result).SetInvalidRange(
        result_offset, result_offset + scan_count);
    }
    return;
  }
  WithValue<T>(segment, Bytes(state), result, [&](auto value) {
    auto* data = duckdb::FlatVector::GetDataMutable<decltype(value)>(result);
    if (scan_type != duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR) {
      std::fill_n(data + result_offset, scan_count, value);
      return;
    }
    data[0] = value;
    result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
    duckdb::FlatVector::SetSize(result, duckdb::count_t(scan_count));
  });
}

template<typename T>
void Select(const ColumnSegment& segment, ColumnScanState& state,
            idx_t vector_count, duckdb::Vector& result, idx_t result_offset,
            const duckdb::SelectionVector&, idx_t sel_count,
            duckdb::ScanVectorType scan_type) {
  Scan<T>(segment, state,
          scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR ? vector_count
                                                                  : sel_count,
          result, result_offset, scan_type);
}

void ScanNulls(const ColumnSegment& segment, ColumnScanState&, idx_t count,
               duckdb::Vector& result) {
  if (segment.stats.CanHaveNull()) {
    duckdb::FlatVector::ValidityMutable(result).SetInvalidRange(0, count);
  }
}

template<typename T>
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t*, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t result_offset) {
  if (!segment.stats.CanHaveNoNull()) {
    auto& validity = duckdb::FlatVector::ValidityMutable(result);
    for (idx_t i = 0; i < count; ++i) {
      validity.SetInvalid(result_offset + result_sel.get_index(i));
    }
    return;
  }
  const auto& scanned =
    state.GetOrCreateSegmentState<Scanned>([&] { return InitScan(segment); });
  WithValue<T>(
    segment, scanned.bytes.IsValid() ? &scanned.bytes : nullptr, result,
    [&](auto value) {
      auto* data = duckdb::FlatVector::GetDataMutable<decltype(value)>(result);
      for (idx_t i = 0; i < count; ++i) {
        data[result_offset + result_sel.get_index(i)] = value;
      }
    });
}

template<typename T>
void Filter(const ColumnSegment& segment, ColumnScanState& state,
            idx_t vector_count, duckdb::Vector& result,
            duckdb::SelectionVector&, idx_t& sel_count,
            duckdb::TableFilterState& filter_state) {
  auto& scanned = utils::downCast<Scanned>(*state.scan_state);
  if (scanned.filtered && !scanned.accepted) {
    sel_count = 0;
    return;
  }
  Scan<T>(segment, state, vector_count, result, 0,
          duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR);
  if (!scanned.filtered) {
    duckdb::SelectionVector accepted;
    idx_t accepted_count = 1;
    filter_state.executor->FilterSelection(accepted, result, 1, accepted_count);
    scanned.filtered = true;
    scanned.accepted = accepted_count != 0;
  }
  if (!scanned.accepted) {
    sel_count = 0;
  }
}

template<typename T>
constexpr ReadFunctions kRead{
  .init_scan = InitScan,
  .scan = Scan<T>,
  .select = Select<T>,
  .filter = Filter<T>,
  .scan_nulls = ScanNulls,
  .fetch_rows = FetchRows<T>,
  .filters_only_selected = true,
};

template<typename T>
constexpr Codec kCodec{
  .kind = Kind::Constant,
  .tables = TablesOf([]<ColumnOutput> { return &kRead<T>; }),
};

bool AnyRowIsNull(const WriteRows& rows) {
  return absl::c_any_of(rows.chunks, [](const WriteChunk& chunk) {
    return !duckdb::FlatVector::Validity(chunk.data)
              .CheckAllValid(chunk.data.size());
  });
}

bool EveryRowIsNull(const WriteRows& rows) {
  return absl::c_none_of(rows.chunks, [](const WriteChunk& chunk) {
    return duckdb::FlatVector::Validity(chunk.data)
             .CountValid(chunk.data.size()) != 0;
  });
}

bool OneText(const PartRows& part, duckdb::BaseStatistics& stats,
             encoding::Buffer& out) {
  duckdb::StatsWriter<duckdb::string_t> writer{part.type};
  const duckdb::string_t* first = nullptr;
  for (const auto& chunk : part.rows.chunks) {
    for (const auto entry : chunk.data.Values<duckdb::string_t>()) {
      const auto& value = entry.GetValueUnsafe();
      if (!first) {
        first = &value;
        writer.Update(value);
      } else if (value == *first) {
        writer.UpdateRepeated(value);
      } else {
        return false;
      }
    }
  }
  SDB_ASSERT(first);
  writer.Merge(stats);
  const auto bytes = first->AsView();
  out.insert(out.end(), bytes.begin(), bytes.end());
  return true;
}

template<typename T>
bool OneNumber(const PartRows& part, duckdb::BaseStatistics& stats) {
  if (stats.GetStatsType() != duckdb::StatisticsType::NUMERIC_STATS) {
    return false;
  }
  duckdb::StatsWriter<T> writer{part.has_sum};
  for (const auto& chunk : part.rows.chunks) {
    for (const auto value : chunk.data.Values<T>()) {
      writer.UpdateMinMax(value.GetValueUnsafe());
    }
    if (!writer.IsConstant()) {
      return false;
    }
    writer.AddRows(chunk.data);
  }
  writer.Merge(stats);
  return duckdb::NumericStats::IsConstant(stats);
}

}  // namespace

const Codec* ConstantCodec(duckdb::PhysicalType physical) noexcept {
  switch (physical) {
    case duckdb::PhysicalType::VARCHAR:
      return &kCodec<duckdb::string_t>;
    case duckdb::PhysicalType::INTERVAL:
      return &kCodec<duckdb::interval_t>;
    default:
      return Resolve<NumericAxis>(
        physical, []<typename T> -> const Codec* { return &kCodec<T>; });
  }
}

std::optional<WrittenPart> WriteConstant(const PartRows& part,
                                         encoding::Buffer& out) {
  WrittenPart written{Kind::Constant,
                      duckdb::BaseStatistics::CreateEmpty(part.type)};
  const auto physical = part.type.InternalType();
  if (part.rows.count == 0) {
    return written;
  }
  if (AnyRowIsNull(part.rows)) {
    if (!EveryRowIsNull(part.rows)) {
      return std::nullopt;
    }
    written.stats.AddCounts(part.rows.count, 0);
    return written;
  }
  const bool constant =
    physical == duckdb::PhysicalType::VARCHAR
      ? OneText(part, written.stats, out)
      : Resolve<NumericAxis>(physical, [&]<typename T> {
          return OneNumber<T>(part, written.stats);
        });
  if (!constant) {
    return std::nullopt;
  }
  return written;
}

}  // namespace irs::codecs
