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
#include <simdjson.h>

#include <cstddef>
#include <cstdint>
#include <iresearch/duckdb.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <string>
#include <string_view>

#include "connector/functions/es.h"

namespace {

enum class Shape {
  Generated,
  Explicit,
  Mixed,
};

struct Bulk {
  std::string body;
  int64_t rows = 0;

  void Report(benchmark::State& state) const {
    state.SetItemsProcessed(state.iterations() * rows);
    state.SetBytesProcessed(state.iterations() *
                            static_cast<int64_t>(body.size()));
  }
};

Bulk Documents(size_t bytes, Shape shape) {
  constexpr std::string_view kActions[] = {"index", "create", "delete"};
  Bulk bulk;
  bulk.body.reserve(bytes + 128 + simdjson::SIMDJSON_PADDING);
  while (bulk.body.size() < bytes) {
    const auto id = bulk.rows++;
    if (shape == Shape::Generated) {
      bulk.body += "{\"index\":{}}\n";
    } else {
      const auto action = kActions[shape == Shape::Mixed ? id % 3 : 0];
      absl::StrAppend(&bulk.body, "{\"", action, R"(":{"_id":")", id, "\"}}\n");
      if (action == "delete") {
        continue;
      }
    }
    absl::StrAppend(&bulk.body, R"({"title":"Blue sky","year":)",
                    2000 + id % 25, "}\n");
  }
  return bulk;
}

void BulkScan(benchmark::State& state, Shape shape) {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  const auto bulk = Documents(state.range(0) * 1024, shape);
  auto query = connection.Prepare(absl::StrCat(
    "SELECT count(year) FROM es_bulk('bench_bulk', '", bulk.body, "')"));
  if (query->HasError()) {
    state.SkipWithError(query->GetError());
    return;
  }
  for (auto _ : state) {
    auto result = query->Execute();
    if (result->HasError()) {
      state.SkipWithError(result->GetError());
      break;
    }
    auto row = result->Fetch();
    if (!row || row->GetValue(0, 0).GetValue<int64_t>() != bulk.rows) {
      state.SkipWithError("Wrong number of mapped documents");
      break;
    }
  }
  bulk.Report(state);
}

void BulkMetadata(benchmark::State& state, Shape shape) {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  auto bulk = Documents(state.range(0) * 1024, shape);
  const auto bytes = bulk.body.size();
  bulk.body.resize(bytes + simdjson::SIMDJSON_PADDING);
  const std::string_view body{bulk.body.data(), bytes};
  for (auto _ : state) {
    sdb::connector::EsBatch batch;
    batch.Parse(*connection.context, "bench_bulk", body, bulk.body.size());
    if (static_cast<int64_t>(batch.items.size()) != bulk.rows) {
      state.SkipWithError("Wrong number of bulk actions");
      break;
    }
  }
  bulk.body.resize(bytes);
  bulk.Report(state);
}

void Sizes(benchmark::Benchmark* bench) {
  bench->ArgName("KiB")->Arg(64)->Arg(8192)->Arg(19 * 1024)->UseRealTime();
}

BENCHMARK_CAPTURE(BulkScan, generated, Shape::Generated)
  ->Apply(Sizes)
  ->Threads(1)
  ->Threads(8);
BENCHMARK_CAPTURE(BulkScan, explicit_id, Shape::Explicit)
  ->Apply(Sizes)
  ->Threads(1)
  ->Threads(8);
BENCHMARK_CAPTURE(BulkMetadata, generated, Shape::Generated)->Apply(Sizes);
BENCHMARK_CAPTURE(BulkMetadata, explicit_id, Shape::Explicit)->Apply(Sizes);
BENCHMARK_CAPTURE(BulkMetadata, mixed, Shape::Mixed)->Apply(Sizes);

int Main(int argc, char** argv) {
  sdb::bench::InitEngine();
  {
    duckdb::Connection connection{irs::Runtime::Get().Db()};
    connection
      .Query(
        R"(CALL es_create_index('bench_bulk', '{"mappings":{"properties":{"title":{"type":"keyword"},"year":{"type":"integer"}}}}'))")
      ->ThrowIfError();
  }
  const int rc = sdb::bench::RunBenchmarks(argc, argv);
  sdb::bench::StopEngine();
  return rc;
}

[[maybe_unused]] const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);

}  // namespace
