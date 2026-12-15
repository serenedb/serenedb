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
#include <iresearch/common/types/hugeint.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/types/uhugeint.hpp>
#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/vector_iterator.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <iresearch/storage/statistics/stats_writer.hpp>
#include <iresearch/storage/statistics/string_stats.hpp>
#include <span>
#include <type_traits>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/numeric_axis.hpp"
#include "iresearch/formats/column/filter_selection.hpp"
#include "iresearch/utils/assert.hpp"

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

std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment,
                                           const ColumnScanState&) {
  auto scanned = std::make_unique<Scanned>();
  if (segment.size != 0) {
    scanned->bytes = segment.Pin();
  }
  return scanned;
}

std::unique_ptr<SegmentScanState> InitValidityScan(const ColumnSegment&,
                                                   const ColumnScanState&) {
  return nullptr;
}

const duckdb::BufferHandle* Bytes(ColumnScanState& state) noexcept {
  const auto& bytes = state.scan_state->Cast<Scanned>().bytes;
  return bytes.IsValid() ? &bytes : nullptr;
}

void FillValidity(const ColumnSegment& segment, duckdb::Vector& result,
                  idx_t start, idx_t count) {
  SDB_ASSERT(segment.stats.CanHaveNull());
  SDB_ASSERT(count != 0);
  SetInvalidRange(duckdb::FlatVector::ValidityMutable(result), start,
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

template<typename T>
T ValueOf(const ColumnSegment& segment, const duckdb::BufferHandle* bytes,
          duckdb::Vector& result) {
  if constexpr (kStored<T>) {
    if (!bytes) {
      return T{};
    }
    const T value{duckdb::const_char_ptr_cast(bytes->Ptr()),
                  static_cast<uint32_t>(segment.size)};
    return value.IsInlined()
             ? value
             : duckdb::StringVector::AddStringOrBlob(result, value);
  } else {
    return duckdb::NumericStats::GetMinUnsafe<T>(segment.stats);
  }
}

template<typename T, ColumnOutput O, typename Write>
void WithValue(const ColumnSegment& segment, const duckdb::BufferHandle* bytes,
               duckdb::Vector& result, OutputArgs args, Write&& write) {
  if constexpr (kStored<T> && ScanColumn::IsDerived(O)) {
    const T stored = bytes ? T{duckdb::const_char_ptr_cast(bytes->Ptr()),
                               static_cast<uint32_t>(segment.size)}
                           : T{};
    if constexpr (O == ColumnOutput::Substring) {
      const auto slice = Slices::Of(
        stored, args, !duckdb::StringStats::CanContainUnicode(segment.stats));
      write(slice.IsInlined()
              ? slice
              : duckdb::StringVector::AddStringOrBlob(result, slice));
    } else {
      write(Output<O>::Of(stored));
    }
  } else {
    write(ValueOf<T>(segment, bytes, result));
  }
}

template<typename T, typename F>
IRS_FORCE_INLINE void ResolveStored(ColumnOutput output, F&& f) {
  if constexpr (kStored<T>) {
    Resolve(output, f);
  } else {
    f.template operator()<ColumnOutput::Values>();
  }
}

template<typename T, ColumnOutput O>
void ScanAs(const ColumnSegment& segment, ColumnScanState& state,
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
  WithValue<T, O>(
    segment, Bytes(state), result, state.output.Args(), [&](auto value) {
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
void Scan(const ColumnSegment& segment, ColumnScanState& state,
          idx_t scan_count, duckdb::Vector& result, idx_t result_offset,
          duckdb::ScanVectorType scan_type) {
  ResolveStored<T>(state.column.Output(),
                   [&]<ColumnOutput O>() IRS_FORCE_INLINE {
                     ScanAs<T, O>(segment, state, scan_count, result,
                                  result_offset, scan_type);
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
  auto* bytes = segment.size == 0 ? nullptr : &state.GetOrInsertHandle(segment);
  ResolveStored<T>(
    state.column.Output(), [&]<ColumnOutput O>() IRS_FORCE_INLINE {
      WithValue<T, O>(
        segment, bytes, result, state.column.Args(), [&](auto value) {
          auto* data =
            duckdb::FlatVector::GetDataMutable<decltype(value)>(result);
          for (idx_t i = 0; i < count; ++i) {
            data[result_offset + result_sel.get_index(i)] = value;
          }
        });
    });
}

template<typename T, ColumnOutput O>
void FilterAs(const ColumnSegment& segment, ColumnScanState& state,
              idx_t vector_count, duckdb::Vector& result, idx_t& sel_count,
              duckdb::TableFilterState& filter_state) {
  constexpr auto kEntire = duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR;
  auto& scanned = state.scan_state->Cast<Scanned>();
  if (!scanned.filtered) {
    const auto& filtered = state.filtered;
    const auto input = kStored<T> && filtered.Derived() ? filtered.Output()
                                                        : ColumnOutput::Values;
    const bool into_result = input == O;
    auto& values = into_result
                     ? result
                     : Scratch(state.values, input == ColumnOutput::Values
                                               ? segment.type
                                               : filtered.Type());
    ResolveStored<T>(input, [&]<ColumnOutput I>() IRS_FORCE_INLINE {
      ScanAs<T, I>(segment, state, vector_count, values, 0, kEntire);
    });
    duckdb::SelectionVector accepted;
    idx_t accepted_count = 1;
    FilterSelection(accepted, values, filter_state, 1, accepted_count);
    scanned.filtered = true;
    scanned.accepted = accepted_count != 0;
    if (scanned.accepted && into_result) {
      return;
    }
  }
  if (!scanned.accepted) {
    sel_count = 0;
    return;
  }
  if constexpr (O != ColumnOutput::FilterOnly) {
    ScanAs<T, O>(segment, state, vector_count, result, 0, kEntire);
  }
}

template<typename T>
void Filter(const ColumnSegment& segment, ColumnScanState& state,
            idx_t vector_count, duckdb::Vector& result,
            duckdb::SelectionVector&, idx_t& sel_count,
            const duckdb::TableFilter&,
            duckdb::TableFilterState& filter_state) {
  ResolveStored<T>(state.output.Output(),
                   [&]<ColumnOutput O>() IRS_FORCE_INLINE {
                     FilterAs<T, O>(segment, state, vector_count, result,
                                    sel_count, filter_state);
                   });
}

template<typename T>
constexpr DecompressionFunction kDecompression{
  .init_scan = InitScan,
  .scan = Scan<T>,
  .select = Select<T>,
  .filter = Filter<T>,
  .fetch_rows = FetchRows<T>,
  .validity = kStored<T> ? CompressionValidity::NoValidityRequired
                         : CompressionValidity::RequiresValidity,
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
  stats.SetHasNullFast();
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
bool EveryValueIsEqual(std::span<const WriteChunk> chunks,
                       duckdb::BaseStatistics& stats, std::string_view& bytes) {
  if constexpr (kStored<T>) {
    duckdb::StatsWriter<T> writer{stats.GetType()};
    const T* first = nullptr;
    for (const auto& chunk : chunks) {
      for (const auto entry : chunk.data.Values<T>()) {
        if (!entry.IsValid()) {
          if (first || !EveryRowIsNull(chunks)) {
            return false;
          }
          stats.SetHasNullFast();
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
    for (const auto& chunk : chunks) {
      for (const auto value : chunk.data.Values<T>()) {
        if (!value.IsValid()) {
          stats.SetHasNullFast();
          continue;
        }
        stats.SetHasNoNullFast();
        stats.UpdateNumericStats<T>(value.GetValue());
      }
      if (!duckdb::NumericStats::IsConstant(stats)) {
        return false;
      }
    }
    return true;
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
      ? EveryValueIsEqual<duckdb::string_t>(data.rows.chunks, stats, bytes)
      : Resolve<NumericAxis>(physical, [&]<typename T>() {
          return EveryValueIsEqual<T>(data.rows.chunks, stats, bytes);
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
        physical, [&]<typename T>() -> const Codec* { return &kCodec<T>; });
  }
}

}  // namespace irs::codecs
