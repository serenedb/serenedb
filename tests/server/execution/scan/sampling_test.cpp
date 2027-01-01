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

#include <random>
#include <vector>

#include "iresearch/vector/selection.hpp"
#include "server/execution/scan/state.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

TEST(sampling_test, selected_rows_match_the_rule_for_one_row) {
  std::mt19937_64 rng{17};
  std::uniform_real_distribution<double> uniform;
  std::vector<duckdb::sel_t> rows(STANDARD_VECTOR_SIZE);
  duckdb::SelectionVector sel(rows.data(), rows.size());
  for (int i = 0; i != 3000; ++i) {
    duckdb::ScanSamplingInfo sampling;
    sampling.do_system_sample = true;
    sampling.sample_phase = uniform(rng);
    sampling.sample_rate = i % 3 == 0 ? uniform(rng)
                           : i % 3 == 1
                             ? 1.0 / static_cast<double>(1 + rng() % 5000)
                             : uniform(rng) / 1000;
    sampling.first_row = i % 2 == 0 ? 0 : rng() % 1000000000000;
    const auto start = rng() % 100000;
    const auto count = rng() % (STANDARD_VECTOR_SIZE + 1);
    std::vector<duckdb::sel_t> expected;
    for (size_t row = 0; row != count; ++row) {
      if (sampling.KeepsRow(start + row)) {
        expected.push_back(static_cast<duckdb::sel_t>(row));
      }
    }
    const auto selected = sampling.SelectRows(start, count, sel);
    ASSERT_EQ(expected,
              (std::vector<duckdb::sel_t>(rows.data(), rows.data() + selected)))
      << sampling.sample_rate << " " << sampling.sample_phase << " "
      << sampling.first_row + start;
    ASSERT_EQ(selected != 0, sampling.KeepsAnyRow(start, count));
  }
}

TEST(sampling_test, a_rate_of_zero_selects_nothing) {
  duckdb::ScanSamplingInfo sampling;
  sampling.sample_rate = 0;
  sampling.sample_phase = 0.75;
  duckdb::SelectionVector sel(STANDARD_VECTOR_SIZE);
  ASSERT_EQ(0, sampling.SelectRows(0, STANDARD_VECTOR_SIZE, sel));
}

}  // namespace
