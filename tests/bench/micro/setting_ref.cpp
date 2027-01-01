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

#include "server/session/connection.hpp"
#include "server/session/settings/settings.hpp"

namespace {

sdb::ConnectionContext& Context() {
  static auto* conn = new duckdb::Connection;
  return *conn->context;
}

void ByIndex(benchmark::State& state) {
  const auto& context = Context();
  for (auto _ : state) {
    benchmark::DoNotOptimize(
      duckdb::Settings::Get<duckdb::SdbLevenshteinMaxTermsSetting>(context));
  }
}

void ByName(benchmark::State& state) {
  const auto& context = Context();
  for (auto _ : state) {
    duckdb::Value value;
    context.TryGetCurrentSetting("sdb_levenshtein_max_terms", value);
    benchmark::DoNotOptimize(value.GetValue<int32_t>());
  }
}

BENCHMARK(ByIndex);
BENCHMARK(ByName);

}  // namespace

static int Main(int argc, char** argv) {
  sdb::bench::InitEngine();
  benchmark::Initialize(&argc, argv);
  if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
    return 1;
  }
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  sdb::bench::StopEngine();
  return 0;
}

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
