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
#include <iresearch/utils/duckdb_engine.hpp>
#include <string>
#include <vector>

#include "network/pg/wire_frames.h"
#include "server/utils/message_buffer.h"

namespace {

duckdb::ClientContext& Context() {
  static auto* conn =
    new duckdb::Connection{irs::DuckDBEngine::Instance().instance()};
  return *conn->context;
}

void RowDescription(benchmark::State& state) {
  const auto columns = static_cast<size_t>(state.range(0));
  const auto length = static_cast<size_t>(state.range(1));
  const std::vector<duckdb::LogicalType> types(columns,
                                               duckdb::LogicalType::INTEGER);
  std::vector<duckdb::Identifier> names;
  names.reserve(columns);
  for (size_t i = 0; i < columns; ++i) {
    auto name = absl::StrCat("c", i, "_");
    name.resize(length, 'x');
    names.emplace_back(std::move(name));
  }
  auto& context = Context();
  sdb::message::Buffer send{16 * 1024, 1 << 20};
  for (auto _ : state) {
    sdb::network::pg::WriteRowDescription(send, context, types, names, {});
    send.Clear();
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * columns));
}

BENCHMARK(RowDescription)->ArgsProduct({{100}, {4, 8, 16, 40}});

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
