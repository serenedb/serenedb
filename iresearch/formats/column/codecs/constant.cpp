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

#include "iresearch/vector/constant.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <optional>
#include <span>
#include <type_traits>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/numeric_axis.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/writer.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/string.hpp"

namespace irs::codecs {
namespace {

using duckdb::idx_t;

template<typename T>
inline constexpr bool kStored = std::is_same_v<T, duckdb::string_t>;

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

std::unique_ptr<SegmentScanState> InitValidityScan(const ColumnSegment&) {
  return nullptr;
}

const duckdb::BufferHandle* Bytes(ColumnScanState& state) noexcept {
  const auto& bytes = utils::downCast<Scanned>(*state.scan_state).bytes;
  return bytes.IsValid() ? &bytes : nullptr;
}

void FillValidity(const ColumnSegment& segment, duckdb::Vector& result,
                  idx_t start, idx_t count) {
  SDB_ASSERT(segment.stats.CanHaveNull());
  SDB_ASSERT(count != 0);
  duckdb::FlatVector::ValidityMutable(result).SetInvalidRange(start,
                                                              start + count);
}

void ScanValidity(const ColumnSegment& segment, ColumnScanState&,
                  idx_t scan_count, duckdb::Vector& result, idx_t result_offset,
                  duckdb::ScanVectorType scan_type) {
  if (scan_type != duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR) {
    FillValidity(segment, result, result_offset, scan_count);
    return;
  }
  SDB_ASSERT(segment.stats.CanHaveNull());
  if (result.GetType().InternalType() == duckdb::PhysicalType::STRUCT ||
      result.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
    duckdb::ConstantVector::SetNull(result, duckdb::count_t(scan_count));
    return;
  }
  result.Flatten();
  FillValidity(segment, result, 0, scan_count);
}

void SelectValidity(const ColumnSegment& segment, ColumnScanState& state, idx_t,
                    duckdb::Vector& result, idx_t result_offset,
                    const duckdb::SelectionVector&, idx_t sel_count,
                    duckdb::ScanVectorType scan_type) {
  if (scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR) {
    ScanValidity(segment, state, sel_count, result, 0, scan_type);
    return;
  }
  FillValidity(segment, result, result_offset, sel_count);
}

void FetchRowsValidity(const ColumnSegment& segment, ColumnFetchState&,
                       const idx_t*, idx_t count, duckdb::Vector& result,
                       const duckdb::SelectionVector& result_sel,
                       idx_t result_offset) {
  SDB_ASSERT(segment.stats.CanHaveNull());
  auto& mask = duckdb::FlatVector::ValidityMutable(result);
  for (idx_t i = 0; i < count; ++i) {
    mask.SetInvalid(result_offset + result_sel.get_index(i));
  }
}

constexpr DecompressionFunction kValidityDecompression{
  .init_scan = InitValidityScan,
  .scan = ScanValidity,
  .select = SelectValidity,
  .fetch_rows = FetchRowsValidity,
};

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
  } else {
    f(duckdb::NumericStats::GetMinUnsafe<T>(segment.stats));
  }
}

template<typename T>
void Scan(const ColumnSegment& segment, ColumnScanState& state,
          idx_t scan_count, duckdb::Vector& result, idx_t result_offset,
          duckdb::ScanVectorType scan_type) {
  if constexpr (kStored<T>) {
    if (!segment.stats.CanHaveNoNull()) {
      if (scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR) {
        duckdb::ConstantVector::SetNull(result, duckdb::count_t(scan_count));
      } else {
        FillValidity(segment, result, result_offset, scan_count);
      }
      return;
    }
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

template<typename T>
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t*, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t result_offset) {
  if constexpr (kStored<T>) {
    if (!segment.stats.CanHaveNoNull()) {
      FetchRowsValidity(segment, state, nullptr, count, result, result_sel,
                        result_offset);
      return;
    }
  }
  WithValue<T>(
    segment, segment.size == 0 ? nullptr : &state.GetOrInsertHandle(segment),
    result, [&](auto value) {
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
DistinctScan DistinctValues(const ColumnSegment& segment,
                            ColumnScanState& state, uint64_t rows, idx_t,
                            duckdb::TableFilterState*, duckdb::Vector& result) {
  Scan<T>(segment, state, 1, result, 0,
          duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
  return {.values = 1, .rows = rows, .different = 1};
}

MarkedRows MarkChanges(const ColumnSegment& segment, ColumnScanState&,
                       uint32_t rows, uint64_t* changes) {
  std::fill_n(changes, (rows + 63) / 64, uint64_t{0});
  return {.known_until = segment.count, .same_until = segment.count};
}

template<typename T>
uint64_t RepeatRuns(const ColumnSegment& segment, ColumnScanState& state,
                    const uint64_t*, idx_t count, duckdb::Vector& result,
                    idx_t result_offset) {
  Scan<T>(segment, state, count, result, result_offset,
          duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
  return segment.count;
}

template<typename T>
constexpr DecompressionFunction kDecompression{
  .init_scan = InitScan,
  .scan = Scan<T>,
  .select = Select<T>,
  .filter = Filter<T>,
  .fetch_rows = FetchRows<T>,
  .distinct_values = DistinctValues<T>,
  .mark_changes = MarkChanges,
  .repeat_runs = RepeatRuns<T>,
  .validity = kStored<T> ? CompressionValidity::NoValidityRequired
                         : CompressionValidity::RequiresValidity,
  .filters_only_selected = true,
};

bool EveryRowIsNull(std::span<const WriteChunk> chunks) {
  return absl::c_none_of(chunks, [](const WriteChunk& chunk) {
    return duckdb::FlatVector::Validity(chunk.data)
             .CountValid(chunk.data.size()) != 0;
  });
}

bool CompressValidity(const Codec& codec, ColumnDataCheckpointData& data) {
  if (!EveryRowIsNull(data.rows.chunks)) {
    return false;
  }
  auto stats = duckdb::BaseStatistics::CreateEmpty(data.type);
  stats.AddCounts(data.rows.count, 0);
  data.flush(codec, std::move(stats), data.rows.count, {}, {});
  return true;
}

constexpr CompressionFunction kValidityFunction{.compress = CompressValidity};

constexpr Codec kValidity{
  .type = duckdb::CompressionType::COMPRESSION_CONSTANT,
  .compression = {&kValidityFunction, 1},
  .decompression = kValidityDecompression,
};

template<typename T>
bool EveryValueIsEqual(const ColumnDataCheckpointData& data,
                       duckdb::BaseStatistics& stats, std::string_view& bytes) {
  if constexpr (kStored<T>) {
    duckdb::StatsWriter<T> writer{data.type};
    const T* first = nullptr;
    for (const auto& chunk : data.rows.chunks) {
      for (const auto entry : chunk.data.Values<T>()) {
        if (!entry.IsValid()) {
          if (first || !EveryRowIsNull(data.rows.chunks)) {
            return false;
          }
          stats.AddCounts(data.rows.count, 0);
          return true;
        }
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
    bytes = first->AsView();
    return true;
  } else {
    if (stats.GetStatsType() != duckdb::StatisticsType::NUMERIC_STATS) {
      return false;
    }
    [[maybe_unused]] std::optional<T> first;
    duckdb::StatsWriter<T> writer{data.has_sum};
    for (const auto& chunk : data.rows.chunks) {
      for (const auto value : chunk.data.Values<T>()) {
        if (value.IsValid()) {
          const T v = value.GetValue();
          if constexpr (std::is_floating_point_v<T>) {
            using Bits = std::conditional_t<sizeof(T) == sizeof(uint64_t),
                                            uint64_t, uint32_t>;
            if (first &&
                std::bit_cast<Bits>(v) != std::bit_cast<Bits>(*first)) {
              return false;
            }
            first = v;
          }
          writer.UpdateMinMax(v);
        }
      }
      if (!writer.IsConstant()) {
        return false;
      }
      writer.AddRows(chunk.data);
    }
    writer.Merge(stats);
    if constexpr (std::is_floating_point_v<T>) {
      if (first) {
        duckdb::NumericStats::SetMin(stats, *first);
        duckdb::NumericStats::SetMax(stats, *first);
      }
    }
    return duckdb::NumericStats::IsConstant(stats);
  }
}

bool CompressRows(const Codec& codec, ColumnDataCheckpointData& data) {
  if (data.rows.count == 0) {
    return false;
  }
  auto stats = duckdb::BaseStatistics::CreateEmpty(data.type);
  std::string_view bytes;
  const auto physical = data.type.InternalType();
  const bool constant =
    physical == duckdb::PhysicalType::VARCHAR
      ? EveryValueIsEqual<duckdb::string_t>(data, stats, bytes)
      : Resolve<NumericAxis>(physical, [&]<typename T> {
          return EveryValueIsEqual<T>(data, stats, bytes);
        });
  if (!constant) {
    return false;
  }
  data.flush(codec, std::move(stats), data.rows.count, bytes, {});
  return true;
}

constexpr CompressionFunction kFunction{.compress = CompressRows};

template<typename T>
constexpr Codec kCodec{
  .type = duckdb::CompressionType::COMPRESSION_CONSTANT,
  .compression = {&kFunction, 1},
  .decompression = kDecompression<T>,
  .outputs = TablesOf([]<ColumnOutput> { return &kDecompression<T>; }),
};

}  // namespace

const Codec* ConstantCodec(duckdb::PhysicalType physical) {
  switch (physical) {
    case duckdb::PhysicalType::BIT:
      return &kValidity;
    case duckdb::PhysicalType::VARCHAR:
      return &kCodec<duckdb::string_t>;
    default:
      return Resolve<NumericAxis>(
        physical, [&]<typename T> -> const Codec* { return &kCodec<T>; });
  }
}

}  // namespace irs::codecs
