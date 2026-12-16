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

#include <array>
#include <cstdint>
#include <cstring>
#include <iresearch/utils/arena_allocator.hpp>
#include <string>

namespace {

constexpr size_t kKiB = size_t{1} << 10;
constexpr size_t kMiB = size_t{1} << 20;

void Put(uint8_t* p, uint64_t value) { std::memcpy(p, &value, sizeof(value)); }

void ReportReserved(benchmark::State& state, size_t reserved, size_t used) {
  state.counters["reserved/used"] =
    static_cast<double>(reserved) / static_cast<double>(used);
}

void SmallObjects(benchmark::State& state) {
  const auto count = static_cast<uint64_t>(state.range(0));
  irs::ArenaAllocator arena{irs::GlobalAccount()};
  for (auto _ : state) {
    for (uint64_t i = 0; i != count; ++i) {
      Put(arena.AllocateAligned(24), i);
    }
    arena.Rewind();
  }
  state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(count));
}

void Strings(benchmark::State& state) {
  const auto count = static_cast<uint64_t>(state.range(0));
  const std::string text(64, 'x');
  std::array<uint8_t, 1024> lengths;
  for (size_t i = 0; i != lengths.size(); ++i) {
    lengths[i] = static_cast<uint8_t>(13 + i * 37 % 52);
  }
  irs::ArenaAllocator arena{irs::GlobalAccount()};
  for (auto _ : state) {
    for (uint64_t i = 0; i != count; ++i) {
      const size_t length = lengths[i % lengths.size()];
      auto* p = arena.Allocate(length);
      std::memcpy(p, text.data(), length);
      benchmark::DoNotOptimize(p);
    }
    arena.Rewind();
  }
  state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(count));
}

void UpperBounds(benchmark::State& state) {
  constexpr uint64_t kCount = 2048;
  const auto bound = static_cast<size_t>(state.range(0));
  const auto used = bound / 8;
  irs::ArenaAllocator arena{irs::GlobalAccount()};
  for (auto _ : state) {
    Put(arena.Allocate(16), 0);
    for (uint64_t i = 0; i != kCount; ++i) {
      auto* p = arena.Allocate(bound);
      Put(p, i);
      arena.Shrink(p, bound, used);
    }
    ReportReserved(state, arena.AllocationSize(), arena.SizeInBytes());
    arena.Rewind();
  }
  state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(kCount));
}

void LargeAmongSmall(benchmark::State& state) {
  constexpr uint64_t kCount = 4096;
  const auto large = static_cast<size_t>(state.range(0));
  irs::ArenaAllocator arena{irs::GlobalAccount()};
  for (auto _ : state) {
    for (uint64_t i = 0; i != kCount; ++i) {
      Put(arena.AllocateAligned(i % 64 == 0 ? large : 32), i);
    }
    ReportReserved(state, arena.AllocationSize(), arena.SizeInBytes());
    arena.Rewind();
  }
  state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(kCount));
}

void Batches(benchmark::State& state) {
  const auto count = static_cast<uint64_t>(state.range(0)) / 64;
  irs::ArenaAllocator arena{irs::GlobalAccount(), irs::kBatchChunks};
  for (auto _ : state) {
    for (uint64_t i = 0; i != count; ++i) {
      Put(arena.AllocateAligned(64), i);
    }
    arena.Rewind();
  }
  state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(count));
}

void NewArena(benchmark::State& state) {
  constexpr uint64_t kCount = 64 * kKiB / 32;
  for (auto _ : state) {
    irs::ArenaAllocator arena{irs::GlobalAccount()};
    for (uint64_t i = 0; i != kCount; ++i) {
      Put(arena.AllocateAligned(32), i);
    }
  }
  state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(kCount));
}

void AllocationSize(benchmark::State& state) {
  irs::ArenaAllocator arena{irs::GlobalAccount()};
  for (int64_t i = 0; i != state.range(0); ++i) {
    benchmark::DoNotOptimize(arena.AllocateAligned(kMiB));
  }
  for (auto _ : state) {
    benchmark::DoNotOptimize(arena.AllocationSize());
  }
}

BENCHMARK(SmallObjects)->Arg(64)->Arg(4096)->Arg(262144);
BENCHMARK(Strings)->Arg(64)->Arg(4096)->Arg(262144);
BENCHMARK(UpperBounds)->Arg(256)->Arg(4 * kKiB)->Arg(100 * kKiB);
BENCHMARK(LargeAmongSmall)->Arg(4 * kKiB)->Arg(64 * kKiB)->Arg(kMiB);
BENCHMARK(Batches)->Arg(16 * kKiB)->Arg(kMiB)->Arg(8 * kMiB);
BENCHMARK(NewArena)->ThreadRange(1, 16);
BENCHMARK(AllocationSize)->Arg(16)->Arg(1024);

}  // namespace
