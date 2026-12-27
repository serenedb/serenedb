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
#include <iresearch/common/types/hugeint.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <iresearch/storage/statistics/numeric_sum.hpp>
#include <iresearch/storage/statistics/string_stats.hpp>
#include <limits>
#include <optional>
#include <type_traits>
#include <utility>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/numeric_axis.hpp"
#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs::codecs {
namespace {

using duckdb::BaseStatistics;
using duckdb::FlatVector;
using duckdb::Hugeint;
using duckdb::hugeint_t;
using duckdb::idx_t;
using duckdb::NumericStats;
using duckdb::ScanVectorType;
using duckdb::SelectionVector;
using duckdb::StringStats;

template<typename T>
struct BlockValues final : SegmentScanState {
  static constexpr size_t kNulls = 3;
  static constexpr auto kEnd = std::numeric_limits<uint64_t>::max();

  size_t RunOf(uint64_t row) const noexcept {
    return size_t{row >= ends[0]} + size_t{row >= ends[1]} +
           size_t{row >= ends[2]};
  }

  bool OneRun(uint64_t row, idx_t count) const noexcept {
    return RunOf(row) == RunOf(row + count - 1);
  }

  template<typename To>
  void Write(uint64_t row, idx_t count, duckdb::Vector& out, To to) const {
    auto* data = FlatVector::GetDataMutable<T>(out);
    for (idx_t i = 0; i != count;) {
      const auto run = RunOf(row + i);
      const auto end = std::min<uint64_t>(count, ends[run] - row);
      if (run == kNulls) {
        SetInvalidRange(FlatVector::ValidityMutable(out), to(i),
                        to(end - 1) + 1);
        return;
      }
      for (; i != end; ++i) {
        data[to(i)] = values[run];
      }
    }
  }

  void WriteConstant(uint64_t row, idx_t count, duckdb::Vector& out) const {
    const auto run = RunOf(row);
    if (run == kNulls) {
      duckdb::ConstantVector::SetNull(out, duckdb::count_t(count));
      return;
    }
    FlatVector::GetDataMutable<T>(out)[0] = values[run];
    out.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
    FlatVector::SetSize(out, duckdb::count_t(count));
  }

  std::array<T, kNulls> values{};
  std::array<uint64_t, kNulls + 1> ends{0, 0, kEnd, kEnd};
};

bool HoldsBounds(const BaseStatistics& stats, bool lengths) {
  using enum duckdb::StringStatsType;
  if (!stats.ValueCount().IsValid()) {
    return false;
  }
  if (lengths) {
    const auto shortest = StringStats::MinStringLength(stats);
    return StringStats::HasMaxStringLength(stats) && shortest.IsValid() &&
           shortest.GetIndex() <
             duckdb::StringStatsData::MAXIMUM_MIN_STRING_LENGTH;
  }
  const auto& type = stats.GetType();
  switch (stats.GetStatsType()) {
    case duckdb::StatisticsType::NUMERIC_STATS:
      return NumericStats::HasMinMax(stats) &&
             (!type.IsTemporal() ||
              (NumericStats::Min(stats) != duckdb::Value::MaximumValue(type) &&
               NumericStats::Max(stats) != duckdb::Value::MinimumValue(type)));
    case duckdb::StatisticsType::STRING_STATS:
      return StringStats::GetMinType(stats) == EXACT_STATS &&
             StringStats::GetMaxType(stats) == EXACT_STATS;
    default:
      return false;
  }
}

template<typename T>
std::pair<T, T> BoundsOf(const BaseStatistics& stats) {
  if constexpr (std::is_same_v<T, duckdb::string_t>) {
    return {T{StringStats::Min(stats)}, T{StringStats::Max(stats)}};
  } else {
    if constexpr (std::is_same_v<T, int64_t>) {
      if (stats.GetStatsType() == duckdb::StatisticsType::STRING_STATS) {
        return {StringStats::MinStringLength(stats).GetIndex(),
                StringStats::MaxStringLength(stats)};
      }
    }
    return {NumericStats::GetMinUnsafe<T>(stats),
            NumericStats::GetMaxUnsafe<T>(stats)};
  }
}

std::optional<hugeint_t> SumOf(const BaseStatistics& stats, bool bounds) {
  const bool wide =
    stats.GetType().InternalType() == duckdb::PhysicalType::INT128;
  if (wide && bounds && NumericStats::GetMinUnsafe<hugeint_t>(stats) < 0) {
    return std::nullopt;
  }
  return stats.Sum();
}

template<typename T>
hugeint_t Wide(T value) {
  if constexpr (std::is_same_v<T, hugeint_t>) {
    return value;
  } else {
    return Hugeint::Convert(value);
  }
}

template<typename T>
void KeepSum(BlockValues<T>& block, hugeint_t sum, uint64_t count,
             hugeint_t low, hugeint_t high) {
  hugeint_t rest;
  const auto highs = hugeint_t::DivMod(
    sum - low * Wide(count), std::max<hugeint_t>(high - low, 1), rest);
  block.values = {static_cast<T>(high), static_cast<T>(low + rest),
                  static_cast<T>(low)};
  block.ends[0] = highs.lower;
  block.ends[1] = highs.lower + (rest != 0);
}

template<typename T, bool Bounds>
std::unique_ptr<SegmentScanState> InitAnswer(const ColumnSegment& segment) {
  const auto& stats = segment.stats;
  const auto count = segment.count - stats.NullCount().GetIndex();
  auto block = std::make_unique<BlockValues<T>>();
  block->ends[2] = count;
  if constexpr (Bounds) {
    const auto [low, high] = BoundsOf<T>(stats);
    block->values = {high, low, low};
    block->ends[0] = block->ends[1] = 1;
    if constexpr (duckdb::SUMMABLE<T>) {
      if (const auto sum = SumOf(stats, true)) {
        KeepSum(*block, *sum, count, Wide(low), Wide(high));
      }
    }
  } else {
    const auto sum = *stats.Sum();
    hugeint_t rest;
    auto low = hugeint_t::DivMod(sum, Wide(count), rest);
    low -= hugeint_t(rest < 0);
    KeepSum(*block, sum, count, low, low + 1);
  }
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
  for (idx_t i = 0; i != count; ++i) {
    block.Write(rows[i], 1, result,
                [&](idx_t) { return at + sel.get_index(i); });
  }
}

template<typename T, bool Bounds>
constexpr DecompressionFunction kAnswer{
  .init_scan = InitAnswer<T, Bounds>,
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
  KeepSum(survivors->lengths, *segment.stats.Sum(), segment.count, 0,
          StringStats::MaxStringLength(segment.stats));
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

bool HoldRows(const BaseStatistics& stats, const ScanColumn& output,
              Answer answer) {
  const auto held = output.ForBlock(stats).Output();
  const bool lengths = held == ColumnOutput::ByteLength;
  return (lengths || held == ColumnOutput::Values) && stats.CanHaveNoNull() &&
         stats.NullCount().IsValid() &&
         (!answer.bounds || HoldsBounds(stats, lengths)) &&
         (!answer.sum || SumOf(stats, answer.bounds));
}

bool HoldNonEmptyRows(const BaseStatistics& stats, const ScanColumn& output,
                      Answer answer) {
  return output.ForBlock(stats).Output() == ColumnOutput::ByteLength &&
         !answer.bounds && StringStats::HasMaxStringLength(stats) &&
         stats.Sum();
}

const DecompressionFunction& StatisticsRows(const ScanColumn& output,
                                            duckdb::PhysicalType physical,
                                            Answer answer) {
  const auto rows = [&]<typename T>() -> const DecompressionFunction* {
    if constexpr (duckdb::SUMMABLE<T>) {
      if (!answer.bounds) {
        return &kAnswer<T, false>;
      }
    }
    SDB_ASSERT(answer.bounds);
    return &kAnswer<T, true>;
  };
  if (output.Derived()) {
    return *rows.template operator()<int64_t>();
  }
  return physical == duckdb::PhysicalType::VARCHAR
           ? *rows.template operator()<duckdb::string_t>()
           : *Resolve<NumericAxis>(physical, rows);
}

const DecompressionFunction& NonEmptyStatisticsRows() { return kSurvivors; }

}  // namespace irs::codecs
