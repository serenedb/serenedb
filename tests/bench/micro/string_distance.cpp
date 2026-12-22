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

#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/utils/string_distance.hpp>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {

constexpr size_t kRows = 2048;
constexpr size_t kLongRows = 64;
constexpr size_t kLongText = 1000;

constexpr std::string_view kLatin[] = {"a", "b", "c", "d", "e", "f", "g", "h",
                                       "i", "k", "l", "m", "n", "o", "p", "r",
                                       "s", "t", "u", "v", "w", " "};
constexpr std::string_view kCyrillic[] = {"а", "б", "в", "г", "д", "е", "ж",
                                          "з", "и", "к", "л", "м", "н", "о",
                                          "п", "р", "с", "т", "у", " "};
constexpr std::string_view kChinese[] = {
  "的", "一", "是", "在", "不", "了", "有", "和", "人", "这", "中", "大",
  "为", "上", "个", "国", "我", "以", "要", "他", "时", "来", "用", "们"};

enum class Script : int64_t {
  Latin,
  Cyrillic,
  Chinese,
};

std::span<const std::string_view> Alphabet(Script script) {
  switch (script) {
    case Script::Latin:
      return kLatin;
    case Script::Cyrillic:
      return kCyrillic;
    case Script::Chinese:
      return kChinese;
  }
}

struct Columns {
  std::vector<std::string> storage;
  std::vector<duckdb::string_t> a;
  std::vector<duckdb::string_t> b;
  std::vector<uint32_t> first;

  Columns(Script script, size_t shortest, size_t longest) {
    const auto alphabet = Alphabet(script);
    const size_t rows = shortest < kLongText ? kRows : kLongRows;
    std::mt19937_64 rng{42};
    storage.reserve(2 * rows);
    const auto draw = [&] {
      std::string& text = storage.emplace_back();
      for (size_t left = shortest + rng() % (longest - shortest + 1); left != 0;
           --left) {
        text += alphabet[rng() % alphabet.size()];
      }
      return duckdb::string_t{std::string_view{text}};
    };
    for (size_t i = 0; i < rows; ++i) {
      a.push_back(draw());
      b.push_back(draw());
    }
    first.resize(rows, 0);
  }
};

template<typename Compute>
void Run(benchmark::State& state, Compute&& compute) {
  const Columns columns{static_cast<Script>(state.range(0)),
                        static_cast<size_t>(state.range(1)),
                        static_cast<size_t>(state.range(2))};
  const bool constant = state.range(3) != 0;
  const auto no_interrupt = [] {};
  const irs::DistanceContext context{
    .check_interrupt = no_interrupt,
    .allocator = duckdb::Allocator::DefaultAllocator()};
  const irs::DistanceBatch batch{
    .unit = irs::TextUnit::Character,
    .a = {.data = columns.a.data(),
          .sel = constant ? columns.first.data() : nullptr,
          .constant = constant},
    .b = {.data = columns.b.data(), .sel = nullptr, .constant = false},
    .rows = nullptr,
    .count = columns.b.size(),
    .context = context};
  for (auto _ : state) {
    compute(batch);
  }
  state.SetItemsProcessed(
    static_cast<int64_t>(state.iterations() * batch.count));
}

template<irs::EditMetric kMetric>
void BM_Edits(benchmark::State& state) {
  std::vector<int64_t> out(kRows);
  Run(state, [&](const irs::DistanceBatch& batch) {
    irs::EditDistances(kMetric, batch, nullptr, out.data());
    benchmark::DoNotOptimize(out.data());
  });
}

void BM_LimitedLevenshtein(benchmark::State& state) {
  std::vector<int64_t> out(kRows);
  const std::vector<uint64_t> limits(kRows, 2);
  Run(state, [&](const irs::DistanceBatch& batch) {
    irs::EditDistances(irs::EditMetric::Levenshtein, batch, limits.data(),
                       out.data());
    benchmark::DoNotOptimize(out.data());
  });
}

void BM_WeightedEdits(benchmark::State& state) {
  std::vector<int64_t> out(kRows);
  Run(state, [&](const irs::DistanceBatch& batch) {
    irs::WeightedEditDistances(
      {.insertion = 2, .deletion = 1, .substitution = 1}, batch, out.data());
    benchmark::DoNotOptimize(out.data());
  });
}

template<irs::JaroMetric kMetric>
void BM_Jaro(benchmark::State& state) {
  std::vector<double> out(kRows);
  Run(state, [&](const irs::DistanceBatch& batch) {
    irs::JaroSimilarities(kMetric, batch, nullptr, out.data());
    benchmark::DoNotOptimize(out.data());
  });
}

void BM_Hamming(benchmark::State& state) {
  std::vector<int64_t> out(kRows);
  Run(state, [&](const irs::DistanceBatch& batch) {
    irs::HammingDistances(batch, out.data());
    benchmark::DoNotOptimize(out.data());
  });
}

void BM_Jaccard(benchmark::State& state) {
  std::vector<double> out(kRows);
  Run(state, [&](const irs::DistanceBatch& batch) {
    irs::JaccardSimilarities(batch, out.data());
    benchmark::DoNotOptimize(out.data());
  });
}

void Shapes(benchmark::Benchmark* benchmark,
            std::span<const std::pair<int64_t, int64_t>> lengths) {
  benchmark->ArgNames({"script", "from", "to", "constant"});
  for (const auto script : {Script::Latin, Script::Cyrillic, Script::Chinese}) {
    for (const auto& [from, to] : lengths) {
      for (const int64_t constant : {0, 1}) {
        benchmark->Args({std::to_underlying(script), from, to, constant});
      }
    }
  }
}

void AnyLength(benchmark::Benchmark* benchmark) {
  static constexpr std::pair<int64_t, int64_t> kLengths[] = {
    {1, 8}, {8, 16}, {16, 64}, {65, 128}, {kLongText, kLongText}};
  Shapes(benchmark, kLengths);
}

void SameLength(benchmark::Benchmark* benchmark) {
  static constexpr std::pair<int64_t, int64_t> kLengths[] = {
    {8, 8}, {16, 16}, {64, 64}, {128, 128}, {kLongText, kLongText}};
  Shapes(benchmark, kLengths);
}

BENCHMARK(BM_Edits<irs::EditMetric::Levenshtein>)->Apply(AnyLength);
BENCHMARK(BM_Edits<irs::EditMetric::DamerauLevenshtein>)->Apply(AnyLength);
BENCHMARK(BM_Edits<irs::EditMetric::OptimalAlignment>)->Apply(AnyLength);
BENCHMARK(BM_Edits<irs::EditMetric::Indel>)->Apply(AnyLength);
BENCHMARK(BM_LimitedLevenshtein)->Apply(AnyLength);
BENCHMARK(BM_WeightedEdits)->Apply(AnyLength);
BENCHMARK(BM_Jaro<irs::JaroMetric::Jaro>)->Apply(AnyLength);
BENCHMARK(BM_Jaro<irs::JaroMetric::JaroWinkler>)->Apply(AnyLength);
BENCHMARK(BM_Hamming)->Apply(SameLength);
BENCHMARK(BM_Jaccard)->Apply(AnyLength);

}  // namespace
