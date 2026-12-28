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

bool ScanSamplingInfo::KeepsRow(idx_t row_idx) const {
  return KeepsAnyRow(row_idx, 1);
}

bool ScanSamplingInfo::KeepsAnyRow(idx_t start_row, idx_t count) const {
  auto before =
    std::floor(LossyNumericCast<double>(first_row + start_row) * sample_rate +
               sample_phase);
  auto after = std::floor(
    LossyNumericCast<double>(first_row + start_row + count) * sample_rate +
    sample_phase);
  return after > before;
}

idx_t ScanSamplingInfo::SelectRows(idx_t start_row, idx_t count,
                                   SelectionVector& sel) const {
  idx_t result_count = 0;
  for (idx_t i = 0; i < count; i++) {
    if (KeepsRow(start_row + i)) {
      sel.set_index(result_count++, i);
    }
  }
  return result_count;
}

}  // namespace duckdb
