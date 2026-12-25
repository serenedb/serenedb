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
/// Copyright holder is SereneDB GmbH
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/container/btree_set.h>
#include <benchmark/benchmark.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <iresearch/core_functions/aggregate/quantile_state.hpp>
#include <iresearch/execution/merge_sort_tree.hpp>
#include <iresearch/utils/wavelet_matrix.hpp>
#include <map>
#include <memory>
#include <numeric>
#include <random>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace {

using duckdb::string_t;

template<typename T>
struct Data {
  std::vector<T> values;
  std::vector<std::string> strings;
};

template<typename T>
Data<T> MakeData(size_t count) {
  std::mt19937_64 rng{42};
  Data<T> data;
  data.values.reserve(count);
  if constexpr (std::is_same_v<T, int64_t>) {
    for (size_t i = 0; i != count; ++i) {
      data.values.push_back(static_cast<int64_t>(rng() % 1000000007));
    }
  } else if constexpr (std::is_same_v<T, double>) {
    std::uniform_real_distribution<double> dist{-1e6, 1e6};
    for (size_t i = 0; i != count; ++i) {
      data.values.push_back(dist(rng));
    }
  } else {
    static constexpr std::string_view kAlphabet =
      "0123456789abcdefghijklmnopqrstuvwxyz";
    data.strings.reserve(count);
    for (size_t i = 0; i != count; ++i) {
      std::string str = "item";
      for (size_t j = 0; j != 16; ++j) {
        str.push_back(kAlphabet[rng() % kAlphabet.size()]);
      }
      data.strings.push_back(std::move(str));
    }
    for (const auto& str : data.strings) {
      data.values.emplace_back(str.data(), static_cast<uint32_t>(str.size()));
    }
  }
  return data;
}

template<typename T>
struct FrameValues {
  void Stage(const T& value) { values.Stage(value); }
  void Load() { values.Load(); }
  void Insert(size_t, const T& value) { values.Insert(value); }
  void Erase(size_t, const T& value) { values.Erase(value); }
  std::pair<T, T> Select(size_t rank) const {
    return {values.Select(rank), values.Select(rank + 1)};
  }

  duckdb::QuantileWindowValues<T> values;
};

template<typename T>
struct MultisetWindow {
  void Insert(size_t, const T& value) {
    set.insert(value);
    if (kth_valid && value < *kth) {
      --kth;
    }
  }
  void Erase(size_t, const T& value) {
    auto it = set.lower_bound(value);
    if (it == kth) {
      kth = std::next(kth);
    } else if (!(*kth < value)) {
      ++kth;
    }
    set.erase(it);
  }
  std::pair<T, T> Select(size_t rank) {
    if (!kth_valid) {
      kth = std::next(set.begin(), rank);
      kth_valid = true;
    }
    return {*kth, *std::next(kth)};
  }

  std::multiset<T> set;
  typename std::multiset<T>::iterator kth;
  bool kth_valid = false;
};

template<typename T>
struct BtreeWindow {
  using Entry = std::pair<T, size_t>;

  void Insert(size_t row, const T& value) {
    const Entry entry{value, row};
    set.insert(entry);
    if (kth_valid && entry < kth) {
      kth = *std::prev(set.find(kth));
    }
  }
  void Erase(size_t row, const T& value) {
    const Entry entry{value, row};
    if (!(kth < entry)) {
      kth = *std::next(set.find(kth));
    }
    set.erase(entry);
  }
  std::pair<T, T> Select(size_t rank) {
    if (!kth_valid) {
      kth = *std::next(set.begin(), rank);
      kth_valid = true;
    }
    auto it = set.find(kth);
    return {it->first, std::next(it)->first};
  }

  absl::btree_set<Entry> set;
  Entry kth{};
  bool kth_valid = false;
};

template<typename Window, typename T>
void BmSlide(benchmark::State& state) {
  const auto width = static_cast<size_t>(state.range(0));
  constexpr size_t kSteps = 1 << 16;
  const auto data = MakeData<T>(width + kSteps);
  const auto& values = data.values;
  const auto rank = (width - 1) / 2;
  for (auto _ : state) {
    state.PauseTiming();
    auto window = std::make_unique<Window>();
    for (size_t i = 0; i != width; ++i) {
      window->Insert(i, values[i]);
    }
    benchmark::DoNotOptimize(window->Select(rank));
    state.ResumeTiming();
    for (size_t i = 0; i != kSteps; ++i) {
      window->Erase(i, values[i]);
      window->Insert(i + width, values[i + width]);
      benchmark::DoNotOptimize(window->Select(rank));
    }
    state.PauseTiming();
    window.reset();
    state.ResumeTiming();
  }
  state.SetItemsProcessed(state.iterations() * kSteps);
}

template<typename Window, typename T>
void BmBuild(benchmark::State& state) {
  const auto width = static_cast<size_t>(state.range(0));
  const auto data = MakeData<T>(width);
  const auto& values = data.values;
  for (auto _ : state) {
    state.PauseTiming();
    auto window = std::make_unique<Window>();
    state.ResumeTiming();
    for (size_t i = 0; i != width; ++i) {
      window->Insert(i, values[i]);
    }
    benchmark::DoNotOptimize(window->Select((width - 1) / 2));
    state.PauseTiming();
    window.reset();
    state.ResumeTiming();
  }
  state.SetItemsProcessed(state.iterations() * width);
}

template<typename T>
void BmLoad(benchmark::State& state) {
  const auto width = static_cast<size_t>(state.range(0));
  const auto data = MakeData<T>(width);
  const auto& values = data.values;
  for (auto _ : state) {
    state.PauseTiming();
    auto window = std::make_unique<FrameValues<T>>();
    state.ResumeTiming();
    for (size_t i = 0; i != width; ++i) {
      window->Stage(values[i]);
    }
    window->Load();
    benchmark::DoNotOptimize(window->Select((width - 1) / 2));
    state.PauseTiming();
    window.reset();
    state.ResumeTiming();
  }
  state.SetItemsProcessed(state.iterations() * width);
}

#define LOAD_BENCH(type)               \
  BENCHMARK_TEMPLATE(BmLoad, type)     \
    ->Name("Load/frame_values/" #type) \
    ->RangeMultiplier(10)              \
    ->Range(10, 1000000)

LOAD_BENCH(int64_t);
LOAD_BENCH(double);
LOAD_BENCH(string_t);

#define WINDOW_BENCH(name, window, type)          \
  BENCHMARK_TEMPLATE(BmSlide, window<type>, type) \
    ->Name("Slide/" name "/" #type)               \
    ->RangeMultiplier(10)                         \
    ->Range(10, 100000);                          \
  BENCHMARK_TEMPLATE(BmBuild, window<type>, type) \
    ->Name("Build/" name "/" #type)               \
    ->RangeMultiplier(10)                         \
    ->Range(10, 100000)

WINDOW_BENCH("frame_values", FrameValues, int64_t);
WINDOW_BENCH("multiset", MultisetWindow, int64_t);
WINDOW_BENCH("btree", BtreeWindow, int64_t);

WINDOW_BENCH("frame_values", FrameValues, double);
WINDOW_BENCH("multiset", MultisetWindow, double);
WINDOW_BENCH("btree", BtreeWindow, double);

WINDOW_BENCH("frame_values", FrameValues, string_t);
WINDOW_BENCH("multiset", MultisetWindow, string_t);
WINDOW_BENCH("btree", BtreeWindow, string_t);

struct Partition {
  std::vector<uint32_t> rows_by_rank;
  std::vector<uint32_t> ranks_by_row;
};

const Partition& MakePartition(size_t count) {
  static std::map<size_t, Partition> partitions;
  auto& partition = partitions[count];
  if (partition.rows_by_rank.empty()) {
    const auto data = MakeData<int64_t>(count);
    partition.rows_by_rank.resize(count);
    std::iota(partition.rows_by_rank.begin(), partition.rows_by_rank.end(), 0);
    std::sort(partition.rows_by_rank.begin(), partition.rows_by_rank.end(),
              [&](uint32_t lhs, uint32_t rhs) {
                return std::pair{data.values[lhs], lhs} <
                       std::pair{data.values[rhs], rhs};
              });
    partition.ranks_by_row.resize(count);
    for (uint32_t rank = 0; rank != count; ++rank) {
      partition.ranks_by_row[partition.rows_by_rank[rank]] = rank;
    }
  }
  return partition;
}

struct MergeSortTreeIndex : duckdb::MergeSortTree<uint32_t, uint32_t> {
  explicit MergeSortTreeIndex(const Partition& partition) {
    absl::c_copy(partition.rows_by_rank,
                 Allocate(partition.rows_by_rank.size()).begin());
    VisitRuns<true>(1, 1,
                    [&](duckdb::idx_t level, duckdb::idx_t begin,
                        duckdb::idx_t end, duckdb::idx_t run_length) {
                      BuildRuns(level, begin, end, run_length);
                    });
  }

  size_t MemoryUsage() const {
    size_t bytes = 0;
    for (const auto& [elements, cascades] : tree) {
      bytes += elements.capacity() * sizeof(uint32_t) +
               cascades.capacity() * sizeof(uint32_t);
    }
    return bytes;
  }

  uint64_t Select(size_t begin, size_t end, size_t k) const {
    const duckdb::SubFrames frames{{begin, end}};
    return SelectNth(frames, k).first;
  }
};

struct WaveletIndex {
  explicit WaveletIndex(const Partition& partition) {
    auto ranks = partition.ranks_by_row;
    const auto size = ranks.size();
    std::vector<uint32_t> scratch(size);
    matrix =
      irs::WaveletMatrix{size, static_cast<size_t>(std::bit_width(size - 1))};
    for (size_t level = 0; level != matrix.Levels(); ++level) {
      matrix.SetZeros(level, matrix.CountZeros(level, ranks.data(), 0, size));
      matrix.Partition(level, ranks.data(), scratch.data(), 0, size, 0);
      ranks.swap(scratch);
    }
  }

  size_t MemoryUsage() const {
    constexpr size_t kLineBytes = 64;
    return matrix.Levels() *
           (matrix.Size() / irs::RankBitVector::kLineBits + 1) * kLineBytes;
  }

  uint64_t Select(size_t begin, size_t end, size_t k) const {
    return matrix.Select(std::array{irs::WaveletMatrix::Range{begin, end}}, 1,
                         k);
  }

  irs::WaveletMatrix matrix;
};

template<typename Index>
void BmTreeBuild(benchmark::State& state) {
  const auto& partition = MakePartition(static_cast<size_t>(state.range(0)));
  size_t bytes = 0;
  for (auto _ : state) {
    Index index{partition};
    bytes = index.MemoryUsage();
    benchmark::DoNotOptimize(index);
  }
  state.counters["bytes"] = static_cast<double>(bytes);
  state.SetItemsProcessed(state.iterations() * partition.ranks_by_row.size());
}

template<typename Index>
void BmTreeSelect(benchmark::State& state) {
  const auto count = static_cast<size_t>(state.range(0));
  const auto width = static_cast<size_t>(state.range(1));
  const auto& partition = MakePartition(count);
  const Index index{partition};
  constexpr size_t kRows = 1 << 18;
  const auto rows = std::min(kRows, count - width);
  for (auto _ : state) {
    for (size_t row = 0; row != rows; ++row) {
      benchmark::DoNotOptimize(index.Select(row, row + width, (width - 1) / 2));
    }
  }
  state.SetItemsProcessed(state.iterations() * rows);
}

#define TREE_BENCH(name, index)           \
  BENCHMARK_TEMPLATE(BmTreeBuild, index)  \
    ->Name("TreeBuild/" name)             \
    ->Arg(1 << 20)                        \
    ->Arg(10 << 20)                       \
    ->Unit(benchmark::kMillisecond);      \
  BENCHMARK_TEMPLATE(BmTreeSelect, index) \
    ->Name("TreeSelect/" name)            \
    ->ArgsProduct({{1 << 20, 10 << 20}, {1000, 100000, 1000000}})

TREE_BENCH("merge_sort_tree", MergeSortTreeIndex);
TREE_BENCH("wavelet_matrix", WaveletIndex);

}  // namespace
