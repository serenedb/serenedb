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

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <benchmark/benchmark.h>

#include <cstdint>
#include <cstdlib>
#include "server/database/engine.hpp"
#include "server/session/result/query_result.hpp"
#include "server/database/runtime.hpp"
#include <string>
#include <string_view>

namespace {

constexpr int64_t kRows = 1'000'000;

void Run(duckdb::Connection& con, const std::string& sql) {
  const auto result = con.Query(sql);
  if (result->HasError()) {
    absl::FPrintF(stderr, "%s\n", result->GetError());
    std::abort();
  }
}

duckdb::DatabaseInstance& Db() {
  auto& db = irs::Runtime::Get().Db();
  static const bool kBuilt = [&] {
    duckdb::Connection con{db};
    Run(con,
        absl::StrCat(
          "CREATE TABLE frames AS SELECT i, (i * 7919) % 1000003 AS random, ",
          "i AS ascending, -i AS descending, ",
          "((i * 7919) % 1000003)::DOUBLE / 8 AS real, ",
          "'the value ' || lpad(((i * 7919) % 1000003)::VARCHAR, 12, '0') ",
          "AS text FROM range(", kRows, ") r(i)"));
    return true;
  }();
  benchmark::DoNotOptimize(kBuilt);
  return db;
}

void BmFrames(benchmark::State& state, std::string_view aggregate,
              std::string_view mode) {
  duckdb::Connection con{Db()};
  Run(con, "SET threads = 1");
  Run(con, absl::StrCat("SET debug_window_mode = '", mode, "'"));
  const auto sql = absl::StrCat("SELECT max(x) FROM (SELECT ", aggregate,
                                " OVER (ORDER BY i ROWS ", state.range(0),
                                " PRECEDING) AS x FROM frames)");
  for (auto _ : state) {
    Run(con, sql);
  }
  state.SetItemsProcessed(state.iterations() * kRows);
}

int Main(int argc, char** argv) {
  sdb::bench::InitEngine();
  const int rc = sdb::bench::RunBenchmarks(argc, argv);
  sdb::bench::StopEngine();
  return rc;
}

[[maybe_unused]] const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);

}  // namespace

#define FRAME_BENCH(name, aggregate)                                     \
  BENCHMARK_CAPTURE(BmFrames, name##_sliding, aggregate, "window")       \
    ->RangeMultiplier(10)                                                \
    ->Range(10, 100'000)                                                 \
    ->Unit(benchmark::kMillisecond);                                     \
  BENCHMARK_CAPTURE(BmFrames, name##_segment_tree, aggregate, "combine") \
    ->RangeMultiplier(10)                                                \
    ->Range(10, 100'000)                                                 \
    ->Unit(benchmark::kMillisecond)

FRAME_BENCH(max_random, "max(random)");
FRAME_BENCH(max_ascending, "max(ascending)");
FRAME_BENCH(max_descending, "max(descending)");
FRAME_BENCH(max_text, "max(text)");
FRAME_BENCH(sum_bigint, "sum(random)");
FRAME_BENCH(sum_double, "sum(real)");
FRAME_BENCH(arg_max, "arg_max(i, random)");
