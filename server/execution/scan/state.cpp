////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/execution/scan/state.hpp"

#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

ScanSamplingInfo ScanSamplingInfo::FromOptions(const SampleOptions& options,
                                               idx_t estimated_row_count) {
  ScanSamplingInfo result;
  result.do_system_sample = options.method == SampleMethod::SYSTEM_SAMPLE;
  if (options.is_percentage) {
    // Percentage-based system sampling
    result.is_percentage = true;
    result.sample_rate = options.sample_size.GetValue<double>() / 100.0;
    return result;
  }
  // Row-count based system sampling: convert target row count to approximate
  // rate. Prefer the pre-calculated sample_rate from the optimizer if
  // available, otherwise derive from estimated_row_count.
  result.is_percentage = false;
  result.target_sample_rows =
    NumericCast<idx_t>(options.sample_size.GetValue<int64_t>());
  if (options.sample_rate > 0) {
    result.sample_rate = std::min(options.sample_rate, 1.0);
  } else {
    result.SetRowCount(estimated_row_count);
  }
  RandomEngine random(options.seed.IsValid()
                        ? static_cast<int64_t>(options.seed.GetIndex())
                        : -1);
  result.sample_phase = random.NextRandom();
  return result;
}

void ScanSamplingInfo::SetRowCount(idx_t row_count) {
  sample_rate = row_count == 0
                  ? 1.0
                  : std::min(static_cast<double>(target_sample_rows) /
                               static_cast<double>(row_count),
                             1.0);
}

double ScanSamplingInfo::KeptBefore(idx_t row_idx) const {
  return std::floor(
    static_cast<double>(static_cast<int64_t>(first_row + row_idx)) *
      sample_rate +
    sample_phase);
}

bool ScanSamplingInfo::KeepsRow(idx_t row_idx) const {
  return KeepsAnyRow(row_idx, 1);
}

bool ScanSamplingInfo::KeepsAnyRow(idx_t start_row, idx_t count) const {
  return KeptBefore(start_row + count) > KeptBefore(start_row);
}

idx_t ScanSamplingInfo::SelectRows(idx_t start_row, idx_t count,
                                   SelectionVector& sel) const {
  static constexpr double JUMP_DISTANCE = 64;
  static constexpr double ROUNDING_ROWS = 2;
  auto* const rows = sel.data();
  const auto rate = sample_rate;
  const auto phase = sample_phase;
  const auto distance = 1.0 / rate;
  const auto first = LossyNumericCast<double>(first_row + start_row);
  const auto end = static_cast<int32_t>(count);
  auto kept = KeptBefore(start_row);
  idx_t selected = 0;
  for (int32_t row = 0; row < end; ++row) {
    if (distance >= JUMP_DISTANCE) {
      const auto next = (kept + 1 - phase) * distance - first - ROUNDING_ROWS;
      if (next > end) {
        break;
      }
      row = std::max(row, static_cast<int32_t>(next));
    }
    const auto after = std::floor((first + (row + 1)) * rate + phase);
    rows[selected] = static_cast<sel_t>(row);
    selected += after > kept;
    kept = after;
  }
  return selected;
}

}  // namespace duckdb
