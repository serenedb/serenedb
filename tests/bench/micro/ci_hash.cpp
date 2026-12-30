////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

// What names that ignore the case of their letters cost over exact ones: the
// hash alone, and lookups in a set, half of which find their name.

#include <absl/hash/hash.h>
#include <benchmark/benchmark.h>

#include <cstdint>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/string/util.hpp"

namespace {

struct Exact {
  using Set = irs::containers::FlatHashSet<std::string>;

  static uint64_t Hash(std::string_view name) { return absl::HashOf(name); }
};

struct AnyCase {
  using Set = duckdb::case_insensitive_set_t;

  static uint64_t Hash(std::string_view name) {
    return duckdb::StringUtil::CIHash(name);
  }
};

std::string MakeName(std::mt19937_64& random, size_t size) {
  constexpr std::string_view kLetters =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_";
  std::string name(size, '\0');
  for (auto& letter : name) {
    letter = kLetters[random() % kLetters.size()];
  }
  return name;
}

template<typename Names>
void BmHash(benchmark::State& state) {
  std::mt19937_64 random{42};
  const auto name = MakeName(random, static_cast<size_t>(state.range(0)));
  std::string_view view = name;
  for (auto _ : state) {
    benchmark::DoNotOptimize(view);
    benchmark::DoNotOptimize(Names::Hash(view));
  }
}
BENCHMARK_TEMPLATE(BmHash, Exact)->RangeMultiplier(2)->Range(4, 1024);
BENCHMARK_TEMPLATE(BmHash, AnyCase)->RangeMultiplier(2)->Range(4, 1024);

template<typename Names>
void BmLookup(benchmark::State& state) {
  constexpr size_t kLookups = 1024;
  std::mt19937_64 random{42};
  const auto make_name = [&] { return MakeName(random, 4 + random() % 17); };
  std::vector<std::string> names(static_cast<size_t>(state.range(0)));
  for (auto& name : names) {
    name = make_name();
  }
  const typename Names::Set set(names.begin(), names.end());
  std::vector<std::string> lookups(kLookups);
  for (auto& name : lookups) {
    name = random() % 2 == 0 ? names[random() % names.size()] : make_name();
  }
  size_t i = 0;
  for (auto _ : state) {
    benchmark::DoNotOptimize(set.contains(lookups[i++ % kLookups]));
  }
}
BENCHMARK_TEMPLATE(BmLookup, Exact)->Arg(100)->Arg(1000)->Arg(10000);
BENCHMARK_TEMPLATE(BmLookup, AnyCase)->Arg(100)->Arg(1000)->Arg(10000);

}  // namespace
