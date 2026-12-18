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
#include <benchmark/benchmark.h>

#include <iresearch/duckdb.hpp>
#include <iresearch/execution/operator/persistent/csv_rejects_table.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <string>

namespace {

void Prepare(duckdb::Connection& connection, int64_t count) {
  connection.BeginTransaction();
  auto& context = *connection.context;
  for (int64_t i = 0; i < count; ++i) {
    auto& tables = duckdb::CSVRejectsTable::GetOrCreate(
      context, absl::StrCat("scans", i), absl::StrCat("errors", i));
    tables.InitializeTable(context);
  }
  connection.Commit();
}

void Lookup(benchmark::State& state) {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  Prepare(connection, state.range(0));
  connection.BeginTransaction();
  const std::string scans = "scans0";
  const std::string errors = "errors0";
  for (auto _ : state) {
    auto& tables =
      duckdb::CSVRejectsTable::GetOrCreate(*connection.context, scans, errors);
    benchmark::DoNotOptimize(tables);
  }
  connection.Commit();
}

void QueryStates(benchmark::State& state) {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  Prepare(connection, state.range(0));
  for (auto _ : state) {
    auto states = connection.context->registered_state->States();
    benchmark::DoNotOptimize(states);
  }
}

BENCHMARK(Lookup)->Arg(1)->Arg(64);
BENCHMARK(QueryStates)->Arg(0)->Arg(1)->Arg(64);

int Main(int argc, char** argv) {
  sdb::bench::InitEngine();
  const int result = sdb::bench::RunBenchmarks(argc, argv);
  sdb::bench::StopEngine();
  return result;
}

[[maybe_unused]] const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);

}  // namespace
