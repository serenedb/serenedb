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
#include <iresearch/utils/default_init_allocator.hpp>
#include <iresearch/utils/tracked.hpp>
#include <memory>
#include <vector>

#include "test_alloc.hpp"

namespace {

struct Plain {
  uint64_t words[8];
};

void NewDelete(benchmark::State& state) {
  for (auto _ : state) {
    auto object = std::make_unique<Plain>();
    benchmark::DoNotOptimize(object.get());
  }
}

void NewDeleteTracked(benchmark::State& state) {
  irs::LocalBudget budget{TestAccount()};
  const irs::TrackedAllocator<> alloc{budget};
  for (auto _ : state) {
    auto object = irs::MakeTrackedUnique<Plain>(alloc);
    benchmark::DoNotOptimize(object.get());
  }
}

template<typename Vector>
void Fill(Vector& values, uint32_t n) {
  benchmark::DoNotOptimize(&values);
  benchmark::ClobberMemory();
  for (uint32_t i = 0; i < n; ++i) {
    values.push_back(i);
  }
  benchmark::DoNotOptimize(values.data());
}

void Growth(benchmark::State& state) {
  const auto n = static_cast<uint32_t>(state.range(0));
  for (auto _ : state) {
    std::vector<uint32_t> values;
    Fill(values, n);
  }
}

void GrowthTracked(benchmark::State& state) {
  const auto n = static_cast<uint32_t>(state.range(0));
  irs::LocalBudget budget{TestAccount()};
  for (auto _ : state) {
    irs::TrackedVector<uint32_t> values{irs::TrackedAllocator<>{budget}};
    Fill(values, n);
  }
}

template<typename T>
void GrowthScratch(benchmark::State& state) {
  const auto n = static_cast<size_t>(state.range(0));
  irs::LocalBudget budget{TestAccount()};
  for (auto _ : state) {
    irs::TrackedScratchVector<T> values{irs::TrackedAllocator<>{budget}};
    for (size_t size = 64; size <= n; size *= 2) {
      values.resize(size);
      benchmark::DoNotOptimize(values.data());
    }
  }
}

BENCHMARK(NewDelete)->ThreadRange(1, 32);
BENCHMARK(NewDeleteTracked)->ThreadRange(1, 32);
BENCHMARK(Growth)->Arg(16)->Arg(1024)->Arg(1 << 20);
BENCHMARK(GrowthTracked)->Arg(16)->Arg(1024)->Arg(1 << 20);
BENCHMARK(GrowthScratch<char>)->Arg(4096)->Arg(1 << 20);
BENCHMARK(GrowthScratch<uint32_t>)->Arg(4096)->Arg(1 << 20);

}  // namespace
