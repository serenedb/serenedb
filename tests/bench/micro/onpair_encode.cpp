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

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iresearch/duckdb.hpp>
#include <iresearch/formats/column/codecs/text/onpair.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <span>
#include <string>
#include <vector>

namespace {

struct Corpus {
  std::vector<std::string> strings;
  std::vector<duckdb::string_t> entries;
  uint64_t bytes = 0;
};

const Corpus& Data() {
  static const Corpus corpus = [] {
    Corpus out;
    const char* path = std::getenv("SDB_BENCH_PARQUET");
    const char* name = std::getenv("SDB_BENCH_COLUMN");
    if (!path || !name) {
      std::fprintf(stderr, "set SDB_BENCH_PARQUET and SDB_BENCH_COLUMN\n");
      std::abort();
    }
    const char* rows = std::getenv("SDB_BENCH_ROWS");
    const char* offset = std::getenv("SDB_BENCH_OFFSET");
    duckdb::Connection con{irs::DuckDBEngine::Instance().instance()};
    const std::string first = offset ? offset : "0";
    auto result = con.Query(
      std::string{"SELECT \""} + name + "\"::VARCHAR FROM read_parquet('" +
      path + "', file_row_number = true) WHERE file_row_number >= " + first +
      " AND file_row_number < " + first + " + " + (rows ? rows : "200000") +
      " AND \"" + name + "\" IS NOT NULL ORDER BY file_row_number");
    if (result->HasError()) {
      std::fprintf(stderr, "load: %s\n", result->GetError().c_str());
      std::abort();
    }
    while (auto chunk = result->Fetch()) {
      if (chunk->size() == 0) {
        break;
      }
      for (duckdb::idx_t i = 0; i < chunk->size(); ++i) {
        out.strings.push_back(chunk->GetValue(0, i).GetValue<std::string>());
      }
    }
    out.entries.reserve(out.strings.size());
    for (const auto& s : out.strings) {
      out.entries.emplace_back(s.data(), static_cast<uint32_t>(s.size()));
      out.bytes += s.size();
    }
    return out;
  }();
  return corpus;
}

const irs::codecs::text::onpair::Codec& Trained() {
  static const auto codec = [] {
    irs::codecs::text::onpair::Codec c;
    const char* bits = std::getenv("SDB_BENCH_BITS");
    c.Train(Data().entries, Data().bytes,
            static_cast<uint8_t>(bits ? std::atoi(bits) : 16));
    return c;
  }();
  return codec;
}

void OnPairEncode(benchmark::State& state) {
  const auto& data = Data();
  const auto& codec = Trained();
  const char* limit = std::getenv("SDB_BENCH_ENCODE_ROWS");
  const auto rows = limit ? std::min<size_t>(std::strtoull(limit, nullptr, 10),
                                             data.entries.size())
                          : data.entries.size();
  const auto entries = std::span{data.entries}.first(rows);
  uint64_t bytes = 0;
  for (const auto& e : entries) {
    bytes += e.GetSize();
  }
  std::vector<uint16_t> codes(bytes + 16);
  std::vector<uint32_t> counts(rows);
  for (auto _ : state) {
    codec.Encode(entries, codes, counts);
    benchmark::DoNotOptimize(codes.data());
  }
  uint64_t tokens = 0;
  for (const auto c : counts) {
    tokens += c;
  }
  state.counters["MB/s"] = benchmark::Counter(
    static_cast<double>(bytes) * static_cast<double>(state.iterations()),
    benchmark::Counter::kIsRate, benchmark::Counter::kIs1000);
  state.counters["tokens"] = static_cast<double>(tokens);
  state.counters["bytes"] = static_cast<double>(bytes);
  std::string table;
  codec.Export(table);
  state.counters["out"] =
    static_cast<double>(tokens * codec.Bits() / 8 + table.size());
  state.counters["ns/token"] = benchmark::Counter(
    static_cast<double>(tokens) * static_cast<double>(state.iterations()),
    benchmark::Counter::kIsRate | benchmark::Counter::kInvert);
}

BENCHMARK(OnPairEncode)->Unit(benchmark::kMillisecond);

void OnPairTrain(benchmark::State& state) {
  const auto& data = Data();
  const char* limit = std::getenv("SDB_BENCH_ENCODE_ROWS");
  const auto rows = limit ? std::min<size_t>(std::strtoull(limit, nullptr, 10),
                                             data.entries.size())
                          : data.entries.size();
  const auto entries = std::span{data.entries}.first(rows);
  uint64_t bytes = 0;
  for (const auto& e : entries) {
    bytes += e.GetSize();
  }
  uint32_t tokens = 0;
  for (auto _ : state) {
    irs::codecs::text::onpair::Codec codec;
    codec.Train(entries, bytes, 16);
    std::string table;
    codec.Export(table);
    tokens = static_cast<uint32_t>(table.size());
    benchmark::DoNotOptimize(table.data());
  }
  state.counters["table"] = static_cast<double>(tokens);
  state.counters["bytes"] = static_cast<double>(bytes);
}

BENCHMARK(OnPairTrain)->Unit(benchmark::kMillisecond);

}  // namespace

static int Main(int argc, char** argv) {
  irs::DuckDBEngine::Instance().Initialize();
  benchmark::Initialize(&argc, argv);
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  irs::DuckDBEngine::Instance().Shutdown();
  return 0;
}

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
