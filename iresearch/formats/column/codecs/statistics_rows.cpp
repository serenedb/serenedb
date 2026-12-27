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

#include "iresearch/formats/column/codecs/statistics_rows.hpp"

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <array>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <iresearch/storage/statistics/string_stats.hpp>
#include <limits>
#include <type_traits>
#include <utility>

#include "iresearch/formats/column/codecs/numeric_axis.hpp"
#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs::codecs {
namespace {

using duckdb::FlatVector;
using duckdb::idx_t;
using duckdb::NumericStats;
using duckdb::ScanVectorType;
using duckdb::SelectionVector;
using duckdb::StringStats;

template<typename T>
struct BlockValues final : SegmentScanState {
  size_t RunOf(uint64_t row) const noexcept {
    return size_t{row >= ends[0]} + size_t{row >= ends[1]};
  }

  T At(uint64_t row) const noexcept { return values[RunOf(row)]; }

  bool OneRun(uint64_t row, idx_t count) const noexcept {
    return RunOf(row) == RunOf(row + count - 1);
  }

  template<typename To>
  void Write(uint64_t row, idx_t count, duckdb::Vector& out, To to) const {
    auto* data = FlatVector::GetDataMutable<T>(out);
    for (idx_t i = 0; i != count;) {
      const auto run = RunOf(row + i);
      const auto end = std::min<uint64_t>(count, ends[run] - row);
      for (; i != end; ++i) {
        data[to(i)] = values[run];
      }
    }
  }

  void WriteConstant(uint64_t row, idx_t count, duckdb::Vector& out) const {
    FlatVector::GetDataMutable<T>(out)[0] = At(row);
    out.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
    FlatVector::SetSize(out, duckdb::count_t(count));
  }

  std::array<T, 3> values{};
  std::array<uint64_t, 3> ends{0, 0, std::numeric_limits<uint64_t>::max()};
};

bool HoldsLengths(const duckdb::BaseStatistics& stats, bool bounds) {
  const auto shortest = StringStats::MinStringLength(stats);
  return StringStats::TotalStringLength(stats).IsValid() &&
         StringStats::HasMaxStringLength(stats) &&
         (!bounds || (shortest.IsValid() &&
                      shortest.GetIndex() <
                        duckdb::StringStatsData::MAXIMUM_MIN_STRING_LENGTH));
}

bool HoldsBounds(const duckdb::BaseStatistics& stats) {
  using enum duckdb::StringStatsType;
  switch (stats.GetStatsType()) {
    case duckdb::StatisticsType::NUMERIC_STATS:
      return NumericStats::HasMinMax(stats);
    case duckdb::StatisticsType::STRING_STATS:
      return StringStats::GetMinType(stats) == EXACT_STATS &&
             StringStats::GetMaxType(stats) == EXACT_STATS;
    default:
      return false;
  }
}

void KeepSum(BlockValues<int64_t>& block, const ColumnSegment& segment,
             int64_t low) {
  const auto high = int64_t{StringStats::MaxStringLength(segment.stats)};
  const auto step = std::max<int64_t>(high - low, 1);
  const auto total = StringStats::TotalStringLength(segment.stats).GetIndex();
  const auto excess = static_cast<int64_t>(total - low * segment.count);
  block.values = {high, low + excess % step, low};
  block.ends[0] = excess / step;
  block.ends[1] = block.ends[0] + (excess % step != 0);
}

template<bool Bounds>
std::unique_ptr<SegmentScanState> InitLengths(const ColumnSegment& segment) {
  SDB_ASSERT(HoldsLengths(segment.stats, Bounds));
  auto block = std::make_unique<BlockValues<int64_t>>();
  KeepSum(*block, segment,
          Bounds ? StringStats::MinStringLength(segment.stats).GetIndex() : 0);
  return block;
}

template<typename T>
std::unique_ptr<SegmentScanState> InitAny(const ColumnSegment&) {
  return std::make_unique<BlockValues<T>>();
}

template<typename T>
std::unique_ptr<SegmentScanState> InitBounds(const ColumnSegment& segment) {
  SDB_ASSERT(HoldsBounds(segment.stats));
  auto block = std::make_unique<BlockValues<T>>();
  const auto& stats = segment.stats;
  if constexpr (std::is_same_v<T, duckdb::string_t>) {
    const duckdb::string_t low{StringStats::Min(stats)};
    block->values = {duckdb::string_t{StringStats::Max(stats)}, low, low};
  } else {
    const auto low = NumericStats::GetMinUnsafe<T>(stats);
    block->values = {NumericStats::GetMaxUnsafe<T>(stats), low, low};
  }
  block->ends[0] = block->ends[1] = 1;
  return block;
}

template<typename T>
void ScanAnswer(const ColumnSegment&, ColumnScanState& state, idx_t count,
                duckdb::Vector& result, idx_t at, ScanVectorType scan_type) {
  const auto& block = utils::downCast<BlockValues<T>>(*state.scan_state);
  const auto row = state.GetPositionInSegment();
  if (scan_type == ScanVectorType::SCAN_ENTIRE_VECTOR &&
      block.OneRun(row, count)) {
    block.WriteConstant(row, count, result);
  } else {
    block.Write(row, count, result, [at](idx_t i) { return at + i; });
  }
}

template<typename T>
void SelectAnswer(const ColumnSegment& segment, ColumnScanState& state, idx_t,
                  duckdb::Vector& result, idx_t at, const SelectionVector& sel,
                  idx_t count, ScanVectorType scan_type) {
  SDB_ASSERT(sel.get_index(count - 1) == count - 1);
  ScanAnswer<T>(segment, state, count, result, at, scan_type);
}

template<typename T>
void PassAnswer(const ColumnSegment& segment, ColumnScanState& state,
                idx_t span, duckdb::Vector& result, SelectionVector&, idx_t&,
                const duckdb::TableFilter&, duckdb::TableFilterState&) {
  ScanAnswer<T>(segment, state, span, result, 0,
                ScanVectorType::SCAN_ENTIRE_VECTOR);
}

template<typename T>
void FetchAnswer(const ColumnSegment& segment, ColumnFetchState& state,
                 const idx_t* rows, idx_t count, duckdb::Vector& result,
                 const SelectionVector& sel, idx_t at) {
  const auto& block = state.GetOrCreateSegmentState<BlockValues<T>>(
    [&] { return segment.function.init_scan(segment); });
  auto* data = FlatVector::GetDataMutable<T>(result) + at;
  for (idx_t i = 0; i != count; ++i) {
    data[sel.get_index(i)] = block.At(rows[i]);
  }
}

template<typename T, auto Init>
constexpr DecompressionFunction kAnswer{
  .init_scan = Init,
  .scan = ScanAnswer<T>,
  .select = SelectAnswer<T>,
  .filter = PassAnswer<T>,
  .fetch_rows = FetchAnswer<T>,
  .validity = CompressionValidity::NoValidityRequired,
};

struct Survivors final : SegmentScanState {
  const DecompressionFunction* emptiness = nullptr;
  std::unique_ptr<SegmentScanState> read;
  BlockValues<int64_t> lengths;
  uint64_t given = 0;
};

std::unique_ptr<SegmentScanState> InitSurvivors(const ColumnSegment& segment) {
  auto survivors = std::make_unique<Survivors>();
  survivors->emptiness = &GetCodec(segment.codec, segment.type.InternalType())
                            ->Functions(segment.column.Output());
  survivors->read = survivors->emptiness->init_scan(segment);
  KeepSum(survivors->lengths, segment, 0);
  return survivors;
}

template<typename F>
Survivors& ReadEmptiness(ColumnScanState& state, F&& read) {
  auto own = std::move(state.scan_state);
  auto& survivors = utils::downCast<Survivors>(*own);
  state.scan_state = std::move(survivors.read);
  const absl::Cleanup restore = [&] {
    survivors.read = std::move(state.scan_state);
    state.scan_state = std::move(own);
  };
  read(*survivors.emptiness);
  return survivors;
}

void FilterSurvivors(const ColumnSegment& segment, ColumnScanState& state,
                     idx_t span, duckdb::Vector& result, SelectionVector& sel,
                     idx_t& count, const duckdb::TableFilter& filter,
                     duckdb::TableFilterState& filter_state) {
  const SelectionVector every_row;
  auto& survivors = ReadEmptiness(state, [&](const auto& emptiness) {
    if (emptiness.filter) {
      const auto filter_only = std::exchange(state.filter_only, true);
      emptiness.filter(segment, state, span, result, sel, count, filter,
                       filter_state);
      state.filter_only = filter_only;
      return;
    }
    emptiness.scan(segment, state, span, result, 0,
                   ScanVectorType::SCAN_FLAT_VECTOR);
    const auto* full = FlatVector::GetData<int64_t>(result);
    const auto& rows = count == span ? every_row : sel;
    idx_t kept = 0;
    for (idx_t i = 0; i != count; ++i) {
      const auto row = rows.get_index(i);
      sel.set_index(kept, row);
      kept += full[row] != 0;
    }
    count = kept;
  });
  if (count == 0) {
    return;
  }
  const auto& lengths = survivors.lengths;
  const auto first = std::exchange(survivors.given, survivors.given + count);
  if (lengths.OneRun(first, count)) {
    lengths.WriteConstant(first, span, result);
    return;
  }
  SDB_ASSERT(result.GetVectorType() == duckdb::VectorType::FLAT_VECTOR);
  const auto& rows = count == span ? every_row : sel;
  lengths.Write(first, count, result,
                [&](idx_t i) { return rows.get_index(i); });
}

void RefuseScan(const ColumnSegment&, ColumnScanState&, idx_t, duckdb::Vector&,
                idx_t, ScanVectorType) {
  throw duckdb::InternalException(
    "the rows of a block are known only behind its filter");
}

constexpr DecompressionFunction kSurvivors{
  .init_scan = InitSurvivors,
  .scan = RefuseScan,
  .filter = FilterSurvivors,
  .validity = CompressionValidity::NoValidityRequired,
};

}  // namespace

bool HoldRows(const duckdb::BaseStatistics& stats, const ScanColumn& output,
              bool bounds) {
  const auto block_output = output.ForBlock(stats);
  if (block_output.Derived()) {
    return block_output.Output() == ColumnOutput::ByteLength &&
           HoldsLengths(stats, bounds);
  }
  return !bounds || HoldsBounds(stats);
}

const DecompressionFunction& StatisticsRows(const ScanColumn& output,
                                            duckdb::PhysicalType physical,
                                            bool bounds) {
  if (output.Derived()) {
    return bounds ? kAnswer<int64_t, InitLengths<true>>
                  : kAnswer<int64_t, InitLengths<false>>;
  }
  const auto rows = [&]<typename T>() -> const DecompressionFunction* {
    return bounds ? &kAnswer<T, InitBounds<T>> : &kAnswer<T, InitAny<T>>;
  };
  return physical == duckdb::PhysicalType::VARCHAR
           ? *rows.template operator()<duckdb::string_t>()
           : *Resolve<NumericAxis>(physical, rows);
}

const DecompressionFunction& NonEmptyStatisticsRows() { return kSurvivors; }

}  // namespace irs::codecs
