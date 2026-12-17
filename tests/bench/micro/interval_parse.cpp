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

#include <benchmark/benchmark.h>

#include <string>
#include <string_view>

#include "iresearch/common/types/interval.hpp"
#include "iresearch/function/cast/default_casts.hpp"

namespace {

void ParseInterval(benchmark::State& state, std::string_view input) {
  duckdb::interval_t result;
  std::string error;
  duckdb::CastParameters parameters{false, &error};
  for (auto _ : state) {
    benchmark::DoNotOptimize(input);
    benchmark::DoNotOptimize(duckdb::Interval::FromCString(
      input.data(), input.size(), result, parameters));
    benchmark::DoNotOptimize(result);
  }
}

BENCHMARK_CAPTURE(ParseInterval, iso_whole, "P1Y2M3DT4H5M6S");
BENCHMARK_CAPTURE(ParseInterval, iso_whole_short, "P1Y2DT3H");
BENCHMARK_CAPTURE(ParseInterval, iso_date, "P1Y2M3D");
BENCHMARK_CAPTURE(ParseInterval, iso_second_fraction, "PT3.123456S");
BENCHMARK_CAPTURE(ParseInterval, iso_hms_second_fraction, "PT1H2M3.123456S");
BENCHMARK_CAPTURE(ParseInterval, iso_time_fractions, "PT1.5H2.25M3.125S");
BENCHMARK_CAPTURE(ParseInterval, iso_date_fractions, "P1.5Y2.25DT3.5H4.125S");
BENCHMARK_CAPTURE(ParseInterval, iso_month_week_fractions, "P1.5M2.5W");
BENCHMARK_CAPTURE(ParseInterval, iso_seven_digits, "PT0.1234567S");
BENCHMARK_CAPTURE(ParseInterval, words, "1.5 days 2.25 hours");

}  // namespace
