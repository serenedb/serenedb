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

#pragma once

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/parser/info/sample_options.hpp"

namespace duckdb {

struct ScanSamplingInfo {
  //! Whether or not to do a system sample during scanning
  bool do_system_sample = false;
  //! Whether the sampling is row-count based or percentage-based
  bool is_percentage = false;
  //! The sampling rate to use (for percentage-based sampling)
  double sample_rate;
  //! The seeded phase used for row-count based systematic sampling
  double sample_phase = 0;
  //! Target number of rows to sample (for row-count based sampling)
  idx_t target_sample_rows = 0;
  idx_t first_row = 0;

  //! The sampling of a TABLESAMPLE pushed into a scan that reads about
  //! estimated_row_count rows
  static ScanSamplingInfo FromOptions(const SampleOptions& options,
                                      idx_t estimated_row_count);
  void SetRowCount(idx_t row_count);
  //! Whether a percentage-based sample keeps the next vector
  bool KeepsVector(RandomEngine& random) const {
    return random.NextRandom() <= sample_rate;
  }
  //! Whether a row-count based sample keeps the row at row_idx; a rate of 1
  //! keeps every row, which callers skip
  bool KeepsRow(idx_t row_idx) const { return KeepsAnyRow(row_idx, 1); }
  bool KeepsAnyRow(idx_t start_row, idx_t count) const {
    return KeptBefore(start_row + count) > KeptBefore(start_row);
  }
  //! Select the rows a row-count based sample keeps of the count rows from
  //! start_row on - returns how many
  idx_t SelectRows(idx_t start_row, idx_t count, SelectionVector& sel) const;

 private:
  double KeptBefore(idx_t row_idx) const;
};

}  // namespace duckdb
