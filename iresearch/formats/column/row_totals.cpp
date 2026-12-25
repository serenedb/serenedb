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

#include "iresearch/formats/column/row_totals.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/common/type_util.hpp>
#include <iresearch/common/types/hugeint.hpp>
#include <iresearch/common/types/validity_range.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <span>
#include <type_traits>

#include "iresearch/formats/column/codecs/numeric/bitpacking_blocks.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/math_utils.hpp"

namespace irs {
namespace {

absl::int128 AsInt128(auto value) { return value; }

absl::int128 AsInt128(duckdb::hugeint_t value) { return value.ToInt128(); }

template<typename Visit>
absl::int128 VisitSummed(const duckdb::LogicalType& type, Visit&& visit) {
  return duckdb::VisitPhysicalType(
    type.InternalType(), [&]<typename T>() -> absl::int128 {
      if constexpr (codecs::numeric::kHasSum<T>) {
        return visit.template operator()<T>();
      }
      SDB_UNREACHABLE();
    });
}

}  // namespace

bool SumFits(const duckdb::BaseStatistics& stats, uint64_t rows) {
  using duckdb::Hugeint;
  using duckdb::NumericStats;
  if (stats.GetType().InternalType() != duckdb::PhysicalType::INT128) {
    return true;
  }
  if (!NumericStats::HasMin(stats) || !NumericStats::HasMax(stats)) {
    return false;
  }
  const auto min = NumericStats::GetMinUnsafe<duckdb::hugeint_t>(stats);
  const auto max = NumericStats::GetMaxUnsafe<duckdb::hugeint_t>(stats);
  const auto count = Hugeint::Convert(rows);
  duckdb::hugeint_t sum;
  return max < min || (Hugeint::TryMultiply(min, count, sum) &&
                       Hugeint::TryMultiply(max, count, sum));
}

void RowTotals::SetNext(duckdb::BaseStatistics& stats, uint64_t count) {
  using codecs::kBlockValues;
  const auto& type = stats.GetType();
  const auto first = _row;
  const auto last = first + count;
  _row = last;
  const bool adds =
    duckdb::BaseStatistics::TotalOf(type) == duckdb::StatsTotal::VALUES &&
    !stats.Total() && SumFits(stats, count);
  const bool constant = adds && stats.IsConstant();
  const bool walks = adds && !constant;
  absl::int128 sum = 0;
  auto framed = walks ? last : first;
  auto framed_end = last;
  if (walks && !_frames.empty()) {
    const auto frame = math::DivCeil64(first, kBlockValues);
    const auto frame_end =
      last == _rows.count ? _frames.size() : last / kBlockValues;
    if (frame < frame_end) {
      sum = absl::c_accumulate(
        std::span{_frames}.subspan(frame, frame_end - frame), sum);
      framed = frame * kBlockValues;
      framed_end = std::min(last, frame_end * kBlockValues);
    }
  }
  uint64_t nulls = 0;
  if (stats.CanHaveNull() || framed != first || framed_end != last) {
    while (_chunk_row + _rows.chunks[_chunk].count <= first) {
      _chunk_row += _rows.chunks[_chunk++].count;
    }
    auto row = _chunk_row;
    for (auto chunk = _chunk; row < last; ++chunk) {
      const auto& [data, rows] = _rows.chunks[chunk];
      const auto from = std::max(first, row);
      const auto end = std::min(last, row + rows);
      const auto& validity = duckdb::FlatVector::Validity(data);
      const auto valid = duckdb::CountValid(validity, from - row, end - row);
      nulls += end - from - valid;
      const auto add = [&](uint64_t begin, uint64_t stop) {
        if (begin < stop) {
          sum += VisitSummed(type, [&]<typename T>() {
            return codecs::numeric::MeasureRows(
                     duckdb::FlatVector::GetData<T>(data), validity,
                     begin - row, stop - row, valid == end - from)
              .sum;
          });
        }
      };
      add(from, std::min(end, framed));
      add(std::max(from, framed_end), end);
      row += rows;
    }
  }
  if (constant) {
    sum = VisitSummed(type, [&]<typename T>() {
      return AsInt128(duckdb::NumericStats::GetMinUnsafe<T>(stats)) *
             absl::int128{count - nulls};
    });
  }
  stats.SetNullCount(nulls);
  if (adds) {
    stats.SetTotal(duckdb::hugeint_t::FromInt128(sum));
  }
}

}  // namespace irs
