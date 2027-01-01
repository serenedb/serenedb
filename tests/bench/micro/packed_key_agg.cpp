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

#include <absl/hash/stable_hash.h>
#include <benchmark/benchmark.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"

namespace {

constexpr size_t kRows = size_t{1} << 21;

uint64_t Mix(uint64_t x) {
  x ^= x >> 33;
  x *= 0xff51afd7ed558ccdULL;
  x ^= x >> 33;
  return x;
}

std::vector<int64_t> Keys(uint64_t distinct, uint64_t run) {
  std::vector<int64_t> keys(kRows);
  uint64_t key = 0;
  for (size_t i = 0; i < kRows; i++) {
    if (i % run == 0) {
      key = Mix(i * 0x9e3779b97f4a7c15ULL) % distinct;
    }
    keys[i] = static_cast<int64_t>(Mix(key + 1));
  }
  return keys;
}

struct Dataset {
  std::string name;
  std::vector<int64_t> keys;
};

const std::vector<Dataset>& Datasets() {
  static const std::vector<Dataset> datasets = {
    {"distinct_1k", Keys(1024, 1)},
    {"distinct_64k", Keys(65536, 1)},
    {"distinct_2m", Keys(kRows, 1)},
    {"runs_userid", Keys(kRows / 4, 5)},
  };
  return datasets;
}

void DuckDBTable(benchmark::State& state, const Dataset& data) {
  duckdb::Connection con;
  auto& context = *con.context;
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  duckdb::DataChunk groups;
  groups.Initialize(allocator, {duckdb::LogicalType::BIGINT});
  duckdb::DataChunk payload;
  const std::vector<duckdb::idx_t> filter;
  size_t total = 0;
  for (auto _ : state) {
    duckdb::GroupedAggregateHashTable ht(context, allocator,
                                         {duckdb::LogicalType::BIGINT});
    for (size_t row = 0; row < kRows; row += STANDARD_VECTOR_SIZE) {
      const size_t count = std::min<size_t>(STANDARD_VECTOR_SIZE, kRows - row);
      groups.Reset();
      std::memcpy(duckdb::FlatVector::GetDataMutable<int64_t>(groups.data[0]),
                  data.keys.data() + row, count * sizeof(int64_t));
      groups.SetChildCardinality(count);
      ht.AddChunk(groups, payload, filter);
    }
    total = ht.Count();
    benchmark::DoNotOptimize(total);
  }
  state.counters["groups"] = static_cast<double>(total);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kRows));
}

void DuckDBSplitTable(benchmark::State& state, const Dataset& data,
                      size_t split_bits) {
  duckdb::Connection con;
  auto& context = *con.context;
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  duckdb::DataChunk groups;
  groups.Initialize(allocator, {duckdb::LogicalType::BIGINT});
  duckdb::DataChunk payload;
  const std::vector<duckdb::idx_t> filter;
  const size_t splits = size_t{1} << split_bits;
  std::vector<std::vector<int64_t>> slices(splits);
  size_t total = 0;
  for (auto _ : state) {
    for (auto& slice : slices) {
      slice.clear();
    }
    for (const int64_t key : data.keys) {
      slices[(absl::StableHash(key) >> 40) & (splits - 1)].push_back(key);
    }
    total = 0;
    for (const auto& slice : slices) {
      duckdb::GroupedAggregateHashTable ht(context, allocator,
                                           {duckdb::LogicalType::BIGINT});
      for (size_t row = 0; row < slice.size(); row += STANDARD_VECTOR_SIZE) {
        const size_t count =
          std::min<size_t>(STANDARD_VECTOR_SIZE, slice.size() - row);
        groups.Reset();
        std::memcpy(duckdb::FlatVector::GetDataMutable<int64_t>(groups.data[0]),
                    slice.data() + row, count * sizeof(int64_t));
        groups.SetChildCardinality(count);
        ht.AddChunk(groups, payload, filter);
      }
      total += ht.Count();
    }
    benchmark::DoNotOptimize(total);
  }
  state.counters["groups"] = static_cast<double>(total);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kRows));
}

class PackedTable {
 public:
  PackedTable() { Resize(1024); }

  void AddChunk(const int64_t* keys, size_t count) {
    uint64_t hashes[STANDARD_VECTOR_SIZE];
    for (size_t i = 0; i < count; i++) {
      hashes[i] = absl::StableHash(keys[i]);
    }
    for (size_t i = 0; i < count; i++) {
      if (2 * (size_ + 1) > slots_.size()) {
        Resize(2 * slots_.size());
      }
      const uint64_t key = static_cast<uint64_t>(keys[i]);
      size_t at = hashes[i] & mask_;
      for (;;) {
        Slot& slot = slots_[at];
        if (slot.count == 0) {
          slot.key = key;
          slot.count = 1;
          size_++;
          break;
        }
        if (slot.key == key) {
          slot.count++;
          break;
        }
        at = (at + 1) & mask_;
      }
    }
  }

  size_t Count() const { return size_; }

 private:
  struct Slot {
    uint64_t key;
    uint64_t count;
  };

  void Resize(size_t capacity) {
    std::vector<Slot> old = std::move(slots_);
    slots_.assign(capacity, Slot{0, 0});
    mask_ = capacity - 1;
    for (const Slot& slot : old) {
      if (slot.count == 0) {
        continue;
      }
      size_t at = absl::StableHash(static_cast<int64_t>(slot.key)) & mask_;
      while (slots_[at].count != 0) {
        at = (at + 1) & mask_;
      }
      slots_[at] = slot;
    }
  }

  std::vector<Slot> slots_;
  size_t mask_ = 0;
  size_t size_ = 0;
};

void Packed(benchmark::State& state, const Dataset& data) {
  size_t total = 0;
  for (auto _ : state) {
    PackedTable ht;
    for (size_t row = 0; row < kRows; row += STANDARD_VECTOR_SIZE) {
      const size_t count = std::min<size_t>(STANDARD_VECTOR_SIZE, kRows - row);
      ht.AddChunk(data.keys.data() + row, count);
    }
    total = ht.Count();
    benchmark::DoNotOptimize(total);
  }
  state.counters["groups"] = static_cast<double>(total);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kRows));
}

class PackedRowTable {
 public:
  PackedRowTable() { Resize(1024); }

  void AddChunk(const int64_t* keys, size_t count) {
    uint32_t starts[STANDARD_VECTOR_SIZE];
    uint32_t lengths[STANDARD_VECTOR_SIZE];
    size_t runs = 0;
    for (size_t i = 0; i < count; i++) {
      if (i > 0 && keys[i] == keys[i - 1]) {
        lengths[runs - 1]++;
        continue;
      }
      starts[runs] = static_cast<uint32_t>(i);
      lengths[runs] = 1;
      runs++;
    }
    uint64_t hashes[STANDARD_VECTOR_SIZE];
    for (size_t r = 0; r < runs; r++) {
      hashes[r] = absl::StableHash(keys[starts[r]]);
    }
    for (size_t r = 0; r < runs; r++) {
      if (2 * (rows_.size() + 1) > keys_.size()) {
        Resize(2 * keys_.size());
      }
      const uint64_t key = static_cast<uint64_t>(keys[starts[r]]);
      size_t at = hashes[r] & mask_;
      for (;;) {
        const uint32_t row = row_of_[at];
        if (row == 0) {
          keys_[at] = key;
          rows_.push_back(Row{key, lengths[r]});
          row_of_[at] = static_cast<uint32_t>(rows_.size());
          break;
        }
        if (keys_[at] == key) {
          rows_[row - 1].count += lengths[r];
          break;
        }
        at = (at + 1) & mask_;
      }
    }
  }

  size_t Count() const { return rows_.size(); }

 private:
  struct Row {
    uint64_t key;
    uint64_t count;
  };

  void Resize(size_t capacity) {
    keys_.assign(capacity, 0);
    row_of_.assign(capacity, 0);
    mask_ = capacity - 1;
    for (size_t i = 0; i < rows_.size(); i++) {
      size_t at = absl::StableHash(static_cast<int64_t>(rows_[i].key)) & mask_;
      while (row_of_[at] != 0) {
        at = (at + 1) & mask_;
      }
      keys_[at] = rows_[i].key;
      row_of_[at] = static_cast<uint32_t>(i + 1);
    }
  }

  std::vector<uint64_t> keys_;
  std::vector<uint32_t> row_of_;
  std::vector<Row> rows_;
  size_t mask_ = 0;
};

void PackedRows(benchmark::State& state, const Dataset& data) {
  size_t total = 0;
  for (auto _ : state) {
    PackedRowTable ht;
    for (size_t row = 0; row < kRows; row += STANDARD_VECTOR_SIZE) {
      const size_t count = std::min<size_t>(STANDARD_VECTOR_SIZE, kRows - row);
      ht.AddChunk(data.keys.data() + row, count);
    }
    total = ht.Count();
    benchmark::DoNotOptimize(total);
  }
  state.counters["groups"] = static_cast<double>(total);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kRows));
}

template<typename Visit>
void ForEachChunk(const std::vector<int64_t>& keys, duckdb::DataChunk& groups,
                  Visit&& visit) {
  for (size_t row = 0; row < keys.size(); row += STANDARD_VECTOR_SIZE) {
    const auto count =
      std::min<size_t>(STANDARD_VECTOR_SIZE, keys.size() - row);
    groups.Reset();
    std::memcpy(duckdb::FlatVector::GetDataMutable<int64_t>(groups.data[0]),
                keys.data() + row, count * sizeof(int64_t));
    groups.SetChildCardinality(count);
    visit();
  }
}

std::vector<int64_t> KeysAt(size_t held, size_t rows, uint64_t known,
                            size_t run) {
  std::vector<int64_t> keys(rows);
  for (size_t i = 0; i < rows; i++) {
    const auto pick = Mix(i * 0x9e3779b97f4a7c15ULL);
    keys[i] = i % run != 0 ? keys[i - 1]
              : pick % 100 < known
                ? static_cast<int64_t>(Mix((pick >> 7) % held + 1))
                : static_cast<int64_t>(Mix(held + i + 1));
  }
  return keys;
}

void LookUpGroups(benchmark::State& state) {
  static constexpr size_t kLookUps = size_t{1} << 19;
  const auto slots = size_t{1} << state.range(0);
  const auto held = std::max<size_t>(slots * state.range(1) / 100, 10);
  duckdb::Connection con;
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  duckdb::DataChunk groups;
  groups.Initialize(allocator, {duckdb::LogicalType::BIGINT});
  duckdb::GroupedAggregateHashTable table(*con.context, allocator,
                                          {duckdb::LogicalType::BIGINT});
  table.Resize(slots);
  duckdb::Vector addresses(duckdb::LogicalType::POINTER);
  std::vector<int64_t> keys(held);
  for (size_t i = 0; i < held; i++) {
    keys[i] = static_cast<int64_t>(Mix(i + 1));
  }
  ForEachChunk(keys, groups,
               [&] { table.FindOrCreateGroups(groups, addresses); });
  keys = KeysAt(held, kLookUps, state.range(2), state.range(3));
  duckdb::AggregateHTLookupState lookup;
  duckdb::SelectionVector found(STANDARD_VECTOR_SIZE);
  for (auto _ : state) {
    ForEachChunk(keys, groups, [&] {
      benchmark::DoNotOptimize(table.LookupGroups(groups, lookup, found));
    });
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * kLookUps));
}

// one chunk through FindOrCreateGroups of a table filled to one level, the table built anew each time; the fastest of three passes over 64 chunks
void GroupChunk(benchmark::State& state) {
  static constexpr size_t kChunks = 64;
  const auto slots = size_t{1} << state.range(0);
  const auto held = std::max<size_t>(slots * state.range(1) / 100, 10);
  duckdb::Connection con;
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  duckdb::DataChunk groups;
  groups.Initialize(allocator, {duckdb::LogicalType::BIGINT});
  duckdb::Vector addresses(duckdb::LogicalType::POINTER);
  std::vector<int64_t> stored(held);
  for (size_t i = 0; i < held; i++) {
    stored[i] = static_cast<int64_t>(Mix(i + 1));
  }
  const auto keys = KeysAt(held, kChunks * STANDARD_VECTOR_SIZE, state.range(2), state.range(3));
  std::vector<double> best(kChunks, 1);
  size_t chunk = 0;
  for (auto _ : state) {
    duckdb::GroupedAggregateHashTable table(*con.context, allocator, {duckdb::LogicalType::BIGINT});
    table.Resize(slots);
    ForEachChunk(stored, groups, [&] { table.FindOrCreateGroups(groups, addresses); });
    groups.Reset();
    std::memcpy(duckdb::FlatVector::GetDataMutable<int64_t>(groups.data[0]), keys.data() + chunk * STANDARD_VECTOR_SIZE, STANDARD_VECTOR_SIZE * sizeof(int64_t));
    groups.SetChildCardinality(STANDARD_VECTOR_SIZE);
    const auto start = std::chrono::steady_clock::now();
    table.FindOrCreateGroups(groups, addresses);
    const std::chrono::duration<double> took = std::chrono::steady_clock::now() - start;
    if (table.Capacity() != slots) {
      state.SkipWithError("the table has grown");
      break;
    }
    state.SetIterationTime(took.count());
    best[chunk] = std::min(best[chunk], took.count());
    chunk = (chunk + 1) % kChunks;
  }
  double sum = 0;
  for (const auto seconds : best) {
    sum += seconds;
  }
  state.counters["best"] = sum * 1e9 / (kChunks * STANDARD_VECTOR_SIZE);
}

// an empty table filled to one level with keys that no iteration before had; the median over the iterations
void FillTable(benchmark::State& state) {
  const auto slots = size_t{1} << state.range(0);
  const auto held = slots * state.range(1) / 100;
  duckdb::Connection con;
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  duckdb::DataChunk groups;
  groups.Initialize(allocator, {duckdb::LogicalType::BIGINT});
  duckdb::Vector addresses(duckdb::LogicalType::POINTER);
  std::vector<int64_t> keys(held);
  std::vector<double> times;
  uint64_t fresh = 0;
  for (auto _ : state) {
    for (auto& key : keys) {
      key = static_cast<int64_t>(Mix(++fresh));
    }
    duckdb::GroupedAggregateHashTable table(*con.context, allocator, {duckdb::LogicalType::BIGINT});
    table.Resize(slots);
    double took = 0;
    ForEachChunk(keys, groups, [&] {
      const auto start = std::chrono::steady_clock::now();
      table.FindOrCreateGroups(groups, addresses);
      took += std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    });
    if (table.Capacity() != slots) {
      state.SkipWithError("the table has grown");
      break;
    }
    state.SetIterationTime(took);
    times.push_back(took);
  }
  std::nth_element(times.begin(), times.begin() + times.size() / 2, times.end());
  state.counters["best"] = times[times.size() / 2] * 1e9 / held;
}

int Main(int argc, char** argv) {
  benchmark::Initialize(&argc, argv);
  if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
    return 1;
  }
  sdb::bench::InitEngine();
  for (const Dataset& data : Datasets()) {
    benchmark::RegisterBenchmark(
      data.name + "/duckdb",
      [&data](benchmark::State& state) { DuckDBTable(state, data); })
      ->Unit(benchmark::kMillisecond);
    for (size_t split_bits : {1, 2, 3, 4, 5}) {
      benchmark::RegisterBenchmark(
        data.name + "/duckdb_split" + std::to_string(size_t{1} << split_bits),
        [&data, split_bits](benchmark::State& state) {
          DuckDBSplitTable(state, data, split_bits);
        })
        ->Unit(benchmark::kMillisecond);
    }
    benchmark::RegisterBenchmark(
      data.name + "/packed_rows",
      [&data](benchmark::State& state) { PackedRows(state, data); })
      ->Unit(benchmark::kMillisecond);
    benchmark::RegisterBenchmark(
      data.name + "/packed",
      [&data](benchmark::State& state) { Packed(state, data); })
      ->Unit(benchmark::kMillisecond);
  }
  benchmark::RegisterBenchmark("look_up", LookUpGroups)
    ->ArgNames({"slots", "full", "known", "run"})
    ->ArgsProduct({{12, 14, 15, 17}, {0, 15, 25, 33, 45, 50, 60}, {0, 50, 100}, {1, 3, 10}});
  auto* const group = benchmark::RegisterBenchmark("group", GroupChunk)
    ->ArgNames({"slots", "full", "known", "run"})
    ->UseManualTime()
    ->Iterations(3 * 64);
  auto* const fill = benchmark::RegisterBenchmark("fill", FillTable)
    ->ArgNames({"slots", "full"})
    ->UseManualTime()
    ->Iterations(300);
  for (const int64_t slots : {12, 13, 14, 15, 17}) {
    for (const int64_t full : {0, 5, 15, 25, 33, 40, 50, 54, 60}) {
      const auto held = (int64_t{1} << slots) * full / 100;
      const auto limit = (int64_t{1} << slots) * 2 / 3;
      if (full > 5 && held < limit) {
        fill->Args({slots, full});
      }
      if (held + STANDARD_VECTOR_SIZE >= limit || slots == 17) {
        continue;
      }
      for (const int64_t known : {0, 50, 100}) {
        for (const int64_t run : {1, 3, 10}) {
          group->Args({slots, full, known, run});
        }
      }
    }
  }
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  sdb::bench::StopEngine();
  return 0;
}

}  // namespace

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
