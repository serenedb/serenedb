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

#include <absl/algorithm/container.h>
#include <benchmark/benchmark.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <functional>
#include <iresearch/utils/ordering/loser_tree.hpp>
#include <iresearch/utils/ordering/position_sort.hpp>
#include <iresearch/utils/ordering/radix_sort.hpp>
#include <iresearch/utils/ordering/select.hpp>
#include <iresearch/utils/ordering/sort_keys.hpp>
#include <iresearch/utils/ordering/top_k.hpp>
#include <iresearch/utils/ordering/unstable_sort.hpp>
#include <random>
#include <span>
#include <string>
#include <vector>

namespace {

using irs::ordering::WordRow;

enum class Values {
  Random,
  Near,
  Few,
  Dominated,
  Ordered,
  Backwards,
};

constexpr std::array kValues{
  std::pair{Values::Random, "random"},
  std::pair{Values::Near, "near"},
  std::pair{Values::Few, "few"},
  std::pair{Values::Dominated, "dominated"},
  std::pair{Values::Ordered, "ordered"},
  std::pair{Values::Backwards, "backwards"},
};

std::vector<uint64_t> Make(Values values, size_t n) {
  std::mt19937_64 rng{n};
  std::array<uint64_t, 16> few;
  absl::c_generate(few, rng);
  std::vector<uint64_t> words(n);
  for (size_t i = 0; i < n; ++i) {
    switch (values) {
      case Values::Random:
        words[i] = rng();
        break;
      case Values::Near:
        words[i] = rng() % 2000;
        break;
      case Values::Few:
        words[i] = few[rng() % few.size()];
        break;
      case Values::Dominated:
        words[i] = rng() % 10 == 0 ? rng() : few[0];
        break;
      case Values::Ordered:
        words[i] = i;
        break;
      case Values::Backwards:
        words[i] = n - i;
        break;
    }
  }
  return words;
}

void Count(benchmark::State& state, size_t n) {
  state.SetItemsProcessed(
    static_cast<int64_t>(state.iterations() * static_cast<int64_t>(n)));
}

void SortPositions(benchmark::State& state, Values values) {
  const auto n = static_cast<size_t>(state.range(0));
  const auto words = Make(values, n);
  const std::array column{words.data()};
  const std::array ranges{irs::ordering::WordRange::Of(words.data(), n)};
  std::vector<uint32_t> order(n);
  std::vector<uint64_t> scratch(2 * n);
  irs::ordering::PositionSorter sorter{column, ranges};
  for (auto _ : state) {
    sorter.Sort(0, n, order.data(), scratch.data());
    benchmark::DoNotOptimize(order.data());
  }
  Count(state, n);
}

void SortRows(benchmark::State& state) {
  const auto n = static_cast<size_t>(state.range(0));
  const auto words = Make(Values::Random, n);
  std::vector<WordRow> rows(2 * n);
  for (auto _ : state) {
    for (size_t i = 0; i < n; ++i) {
      rows[i] = {words[i], i};
    }
    benchmark::DoNotOptimize(irs::ordering::RadixSort(
      rows.data(), rows.data() + n, n,
      irs::ordering::OneWord{[](const WordRow& row) { return row.word; }}));
  }
  Count(state, n);
}

constexpr auto kLess = [](const WordRow& lhs, const WordRow& rhs) {
  return lhs.word < rhs.word;
};

template<typename Run>
void OverRows(benchmark::State& state, Run run) {
  const auto n = static_cast<size_t>(state.range(0));
  const auto words = Make(Values::Random, n);
  std::vector<WordRow> rows(n);
  for (auto _ : state) {
    for (size_t i = 0; i < n; ++i) {
      rows[i] = {words[i], i};
    }
    run(std::span{rows});
    benchmark::DoNotOptimize(rows.data());
  }
  Count(state, n);
}

void KeepBestRows(benchmark::State& state, Values values) {
  constexpr size_t kBatch = 2048;
  constexpr size_t kRows = kBatch << 9;
  const auto k = static_cast<size_t>(state.range(0));
  const auto words = Make(values, kRows);
  const irs::ordering::OneWord keys{
    [](const WordRow& row) { return row.word; }};
  std::array<WordRow, kBatch> batch;
  for (auto _ : state) {
    irs::ordering::TopRows top{k, keys};
    for (size_t row = 0; row < kRows; row += kBatch) {
      const uint64_t bound = top.Full() ? top.Worst().word : ~uint64_t{0};
      size_t entering = 0;
      for (size_t i = 0; i < kBatch; ++i) {
        batch[entering] = {words[row + i], row + i};
        entering += words[row + i] < bound;
      }
      top.Add(std::span{batch}.first(entering));
    }
    benchmark::DoNotOptimize(top.Worst());
  }
  Count(state, kRows);
}

struct Head {
  uint64_t words[2];
};

struct HeadBefore {
  static uint64_t Word(const Head& head) { return head.words[0]; }

  bool operator()(const Head& lhs, const Head& rhs) const {
    return lhs.words[0] != rhs.words[0] ? lhs.words[0] < rhs.words[0]
                                        : lhs.words[1] < rhs.words[1];
  }
};

void ReplayLosers(benchmark::State& state) {
  constexpr size_t kRows = size_t{1} << 16;
  const auto leaves = static_cast<size_t>(state.range(0));
  auto words = Make(Values::Random, kRows);
  absl::c_sort(words);
  std::mt19937_64 rng{7};
  std::vector<size_t> run_of(kRows);
  absl::c_generate(run_of, [&] { return rng() % leaves; });
  std::vector<std::vector<uint64_t>> runs(leaves);
  for (size_t i = 0; i < kRows; ++i) {
    runs[run_of[i]].push_back(words[i]);
  }
  for (auto& run : runs) {
    run.push_back(~uint64_t{0});
  }
  std::vector<size_t> at(leaves);
  for (auto _ : state) {
    absl::c_fill(at, 0);
    irs::ordering::LoserTree<Head, HeadBefore> tree{
      leaves, HeadBefore{},
      [&](size_t leaf) { return Head{{runs[leaf][0], leaf}}; }};
    uint64_t sum = 0;
    for (size_t i = 0; i < kRows; ++i) {
      const Head winner = tree.Winner();
      const size_t leaf = winner.words[1];
      sum += winner.words[0];
      tree.Replay(leaf, Head{{runs[leaf][++at[leaf]], leaf}});
    }
    benchmark::DoNotOptimize(sum);
  }
  Count(state, kRows);
}

[[maybe_unused]] const bool kRegistered = [] {
  for (const auto& [values, name] : kValues) {
    benchmark::RegisterBenchmark(
      "SortPositions/" + std::string{name},
      [values](benchmark::State& state) { SortPositions(state, values); })
      ->Arg(1000)
      ->Arg(32768)
      ->Arg(1000000);
    benchmark::RegisterBenchmark(
      "KeepBestRows/" + std::string{name},
      [values](benchmark::State& state) { KeepBestRows(state, values); })
      ->Arg(10)
      ->Arg(1000)
      ->Arg(100000);
  }
  const auto over = [](const char* name, auto run) {
    benchmark::RegisterBenchmark(
      name, [run](benchmark::State& state) { OverRows(state, run); })
      ->Arg(1000)
      ->Arg(100000);
  };
  over("SortCompared/std", [](std::span<WordRow> rows) {
    std::sort(rows.begin(), rows.end(), kLess);
  });
  over("SortCompared/ours", [](std::span<WordRow> rows) {
    irs::ordering::UnstableSort(rows.data(), rows.size(), kLess);
  });
  over("Median/std", [](std::span<WordRow> rows) {
    std::nth_element(rows.begin(),
                     rows.begin() + static_cast<ptrdiff_t>(rows.size() / 2),
                     rows.end(), kLess);
  });
  over("Median/ours", [](std::span<WordRow> rows) {
    irs::ordering::Select(rows.data(), rows.size(), rows.size() / 2, kLess);
  });
  return true;
}();

BENCHMARK(SortRows)->Arg(1000)->Arg(32768)->Arg(1000000);
BENCHMARK(ReplayLosers)->Arg(10)->Arg(100)->Arg(1000);

}  // namespace
