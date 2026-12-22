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

#include "connector/functions/es_bulk.h"

#include <absl/strings/str_cat.h>
#include <benchmark/benchmark.h>
#include <simdjson.h>

#include <cstddef>
#include <cstdint>
#include <iresearch/duckdb.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "pg/connection_context.h"

namespace {

enum class Shape {
  Generated,
  Explicit,
  Spaced,
  Alternating,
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
    if (shape == Shape::Generated ||
        (shape == Shape::Alternating && id % 2 == 0)) {
      bulk.body += "{\"index\":{}}\n";
    } else if (shape == Shape::Spaced) {
      absl::StrAppend(&bulk.body, R"({ "index" : { "_id" : "v-)", id,
                      "\" , \"_index\" : \"bench_bulk\" } }\r\n");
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

void Scan(benchmark::State& state, duckdb::PreparedStatement& query,
          int64_t rows) {
  if (query.HasError()) {
    state.SkipWithError(query.GetError());
    return;
  }
  for (auto _ : state) {
    auto result = query.Execute();
    if (result->HasError()) {
      state.SkipWithError(result->GetError());
      break;
    }
    auto row = result->Fetch();
    if (!row || row->GetValue(0, 0).GetValue<int64_t>() != rows) {
      state.SkipWithError("Wrong number of mapped documents");
      break;
    }
  }
}

void BulkScan(benchmark::State& state, Shape shape) {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  const auto bulk = Documents(state.range(0) * 1024, shape);
  auto query = connection.Prepare(absl::StrCat(
    "SELECT count(year) FROM es_bulk('bench_bulk', '", bulk.body, "')"));
  Scan(state, *query, bulk.rows);
  bulk.Report(state);
}

void BulkSource(benchmark::State& state, Shape shape) {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  auto bulk = Documents(state.range(0) * 1024, shape);
  const auto bytes = bulk.body.size();
  bulk.body.resize(bytes + simdjson::SIMDJSON_PADDING);
  std::vector<std::vector<sdb::connector::EsBulkItem>> items;
  const auto padded = std::make_shared<const std::string>(bulk.body);
  const sdb::connector::EsBulkInput input{
    .body = padded,
    .limit = padded->data() + padded->size(),
    .items = &items,
    .bytes = bytes,
    .require_index = shape == Shape::Spaced};
  auto query = connection.Prepare(
    absl::StrCat("SELECT count(year) FROM es_bulk_source('bench_bulk', ",
                 sdb::connector::EsBulkIsParallel(bytes) ? "true)" : "false)"));
  auto& session = sdb::ConnectionContext::Get(*connection.context);
  session.SetSideChannel(&input);
  Scan(state, *query, bulk.rows);
  session.SetSideChannel<const sdb::connector::EsBulkInput>(nullptr);
  bulk.body.resize(bytes);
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

void BulkUpdate(benchmark::State& state, std::string_view request,
                int64_t stored, int64_t written) {
  using namespace sdb::connector;
  constexpr size_t kItems = 500;
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  std::string body{request};
  body.resize(request.size() + simdjson::SIMDJSON_PADDING);
  std::vector<std::string> ids;
  std::vector<EsWriteItem> items(kItems);
  std::vector<EsWriteItem*> group;
  for (size_t i = 0; i < kItems; ++i) {
    ids.push_back(std::to_string(i));
  }
  for (size_t i = 0; i < kItems; ++i) {
    items[i] = {.index = "bench_bulk",
                .id = ids[i],
                .source = {body.data(), request.size()},
                .action = EsAction::Update};
    group.push_back(&items[i]);
  }
  const EsItemsById known;
  const EsBulkInput input{
    .limit = body.data() + body.size(), .group = group, .ids = &known};
  auto query = connection.Prepare(absl::StrCat(
    "SELECT count(_id) FROM es_update_source('bench_bulk', (SELECT i::VARCHAR, "
    R"('{"title":"SereneDB","year":2024,"info":{"tags":["a","b"],)"
    R"("count":12}}' FROM range()",
    stored, ") r(i)))"));
  auto& session = sdb::ConnectionContext::Get(*connection.context);
  session.SetSideChannel(&input);
  Scan(state, *query, written);
  session.SetSideChannel<const EsBulkInput>(nullptr);
  state.SetItemsProcessed(state.iterations() * kItems);
}

void BulkDelete(benchmark::State& state, bool list) {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  std::string sql = "DELETE FROM es.bench_bulk WHERE ";
  std::vector<std::string> ids;
  for (int64_t i = 0; i < state.range(0); ++i) {
    ids.emplace_back(absl::StrCat("v-", i));
  }
  if (list) {
    sql += "list_contains($1, _id)";
  } else {
    sql += "_id IN (";
    for (const auto& id : ids) {
      absl::StrAppend(&sql, "'", id, "',");
    }
    sql.back() = ')';
  }
  auto statements = connection.ExtractStatements(sql + " RETURNING _id");
  auto& statement = *statements.front();
  statement.query.clear();
  for (auto _ : state) {
    duckdb::QueryParameters parameters;
    duckdb::identifier_map_t<duckdb::BoundParameterData> values;
    if (list) {
      std::vector<duckdb::Value> keys(ids.begin(), ids.end());
      values.try_emplace(
        duckdb::Identifier{"1"},
        duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, std::move(keys)));
      parameters.statement_args = &values;
    }
    auto result = connection.Submit(statement.Copy(), parameters);
    if (result->HasError()) {
      state.SkipWithError(result->GetError());
      break;
    }
    if (result->RowCount() != 0) {
      state.SkipWithError("Deleted an unrelated document");
      break;
    }
  }
  state.SetItemsProcessed(state.iterations() * state.range(0));
}

std::string InsertBatch(int first, int step = 2, int count = 500) {
  std::string sql =
    "INSERT INTO es.bench_keys SELECT * FROM es_bulk('bench_keys', '";
  for (int i = 0; i < count; ++i) {
    absl::StrAppend(&sql, R"({"index":{"_id":")", first + step * i,
                    "\"}}\n{}\n");
  }
  return sql + "') RETURNING _id";
}

void BulkInsert(benchmark::State& state, int first, int step, int count) {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  auto query = connection.Prepare(InsertBatch(first, step, count));
  if (query->HasError()) {
    state.SkipWithError(query->GetError());
    return;
  }
  for (auto _ : state) {
    connection.BeginTransaction();
    auto result = query->Execute();
    connection.Rollback();
    if (result->HasError()) {
      state.SkipWithError(result->GetError());
      break;
    }
    if (result->RowCount() != static_cast<size_t>(count)) {
      state.SkipWithError("Wrong number of inserted documents");
      break;
    }
  }
  state.SetItemsProcessed(state.iterations() * count);
}

void InsertThreads(benchmark::Benchmark* bench) {
  bench->Threads(1)->Threads(8)->UseRealTime();
}

BENCHMARK_CAPTURE(BulkUpdate, changed, R"({"doc":{"year":2026}})", 500, 500)
  ->Apply(InsertThreads);
BENCHMARK_CAPTURE(BulkUpdate, nested, R"({"doc":{"info":{"count":13}}})", 500,
                  500)
  ->Apply(InsertThreads);
BENCHMARK_CAPTURE(BulkUpdate, noop, R"({"doc":{"year":2024}})", 500, 0)
  ->Apply(InsertThreads);
BENCHMARK_CAPTURE(BulkUpdate, upsert,
                  R"({"doc":{"year":2026},"doc_as_upsert":true})", 0, 500)
  ->Apply(InsertThreads);

BENCHMARK_CAPTURE(BulkInsert, disjoint, 200000, 2, 500)->Apply(InsertThreads);
BENCHMARK_CAPTURE(BulkInsert, overlapping, 100001, 2, 500)
  ->Apply(InsertThreads);
BENCHMARK_CAPTURE(BulkInsert, spanning, 100001, 14, 500)->Apply(InsertThreads);
BENCHMARK_CAPTURE(BulkInsert, large, 200000, 2, 16000)->Apply(InsertThreads);
BENCHMARK_CAPTURE(BulkInsert, large_overlap, 100001, 2, 16000)
  ->Apply(InsertThreads);

void Sizes(benchmark::Benchmark* bench) {
  bench->ArgName("KiB")->Arg(64)->Arg(8192)->Arg(19 * 1024)->UseRealTime();
}

void ScanSizes(benchmark::Benchmark* bench) {
  Sizes(bench);
  bench->Threads(1)->Threads(8);
}

BENCHMARK_CAPTURE(BulkScan, generated, Shape::Generated)->Apply(ScanSizes);
BENCHMARK_CAPTURE(BulkScan, explicit_id, Shape::Explicit)->Apply(ScanSizes);
BENCHMARK_CAPTURE(BulkScan, alternating, Shape::Alternating)->Apply(ScanSizes);
BENCHMARK_CAPTURE(BulkSource, generated, Shape::Generated)->Apply(ScanSizes);
BENCHMARK_CAPTURE(BulkSource, explicit_id, Shape::Explicit)->Apply(ScanSizes);
BENCHMARK_CAPTURE(BulkSource, spaced, Shape::Spaced)->Apply(ScanSizes);
BENCHMARK_CAPTURE(BulkMetadata, generated, Shape::Generated)->Apply(Sizes);
BENCHMARK_CAPTURE(BulkMetadata, explicit_id, Shape::Explicit)->Apply(Sizes);
BENCHMARK_CAPTURE(BulkMetadata, mixed, Shape::Mixed)->Apply(Sizes);

void DeleteSizes(benchmark::Benchmark* bench) {
  bench->Arg(1)->Arg(8)->Arg(16)->Arg(32)->Arg(500)->Arg(2048)->UseRealTime();
}

BENCHMARK_CAPTURE(BulkDelete, literals, false)->Apply(DeleteSizes);
BENCHMARK_CAPTURE(BulkDelete, id_list, true)->Apply(DeleteSizes);

int Main(int argc, char** argv) {
  sdb::bench::InitEngine();
  {
    duckdb::Connection connection{irs::Runtime::Get().Db()};
    connection
      .Query(
        R"(CALL es_create_index('bench_bulk', '{"mappings":{"properties":{"title":{"type":"keyword"},"year":{"type":"integer"}}}}'))")
      ->ThrowIfError();
    connection
      .Query(
        "INSERT INTO es.bench_bulk SELECT * FROM es_doc('bench_bulk', 'keep', "
        "'{}')")
      ->ThrowIfError();
    connection.Query("CALL es_create_index('bench_keys', '{}')")
      ->ThrowIfError();
    for (int i = 0; i < 7; ++i) {
      connection.Query(InsertBatch(100000 + 1000 * i))->ThrowIfError();
    }
  }
  const int rc = sdb::bench::RunBenchmarks(argc, argv);
  sdb::bench::StopEngine();
  return rc;
}

[[maybe_unused]] const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);

}  // namespace
