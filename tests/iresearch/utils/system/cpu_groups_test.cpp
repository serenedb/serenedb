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

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <thread>
#include <vector>

#include "iresearch/utils/system/cpu_groups.hpp"

namespace {

using irs::CpuGroups;

void ExpectSeat(const CpuGroups& groups, int64_t cpu, size_t group, size_t seat,
                size_t seats) {
  const auto found = groups.SeatOf(cpu);
  EXPECT_EQ(group, found.group) << cpu;
  EXPECT_EQ(seat, found.seat) << cpu;
  EXPECT_EQ(seats, found.seats) << cpu;
}

TEST(CpuGroupsTest, HyperThreadsAndCoresOfACacheAreNeighbours) {
  std::vector<CpuGroups::Cpu> cpus;
  for (int64_t cpu = 0; cpu != 16; ++cpu) {
    cpus.push_back({.id = cpu, .core = cpu % 8, .cache = cpu % 8 / 4 * 4});
  }
  const CpuGroups groups{cpus, 1 << 20};
  EXPECT_EQ(2, groups.Count());
  EXPECT_EQ(4, groups.Cores());
  EXPECT_EQ(1 << 20, groups.CacheBytes());
  size_t seat = 0;
  for (const int64_t cpu : {0, 8, 1, 9, 2, 10, 3, 11}) {
    ExpectSeat(groups, cpu, 0, seat, 8);
    ExpectSeat(groups, cpu + 4, 1, seat, 8);
    ++seat;
  }
}

TEST(CpuGroupsTest, AThreadHasAShareOfTheCaches) {
  std::vector<CpuGroups::Cpu> cpus;
  for (int64_t cpu = 0; cpu != 16; ++cpu) {
    cpus.push_back({.id = cpu, .core = cpu % 8, .cache = cpu % 8 / 4 * 4});
  }
  const CpuGroups groups{cpus, 1024};
  EXPECT_EQ(1024, groups.CacheBytesPerThread(1));
  EXPECT_EQ(1024, groups.CacheBytesPerThread(2));
  EXPECT_EQ(512, groups.CacheBytesPerThread(4));
  EXPECT_EQ(128, groups.CacheBytesPerThread(16));
  EXPECT_EQ(1024, groups.LeastCacheBytesPerThread(1));
  EXPECT_EQ(512, groups.LeastCacheBytesPerThread(2));
  EXPECT_EQ(256, groups.LeastCacheBytesPerThread(4));
  EXPECT_EQ(256, groups.LeastCacheBytesPerThread(8));
  EXPECT_EQ(128, groups.LeastCacheBytesPerThread(16));
  const CpuGroups with_private{cpus, 1024, 512, 4};
  EXPECT_EQ(1536, with_private.CacheBytes());
  EXPECT_EQ(1024 + 128, with_private.CacheBytesPerThread(1));
  EXPECT_EQ(1024 + 128, with_private.CacheBytesPerThread(2));
  EXPECT_EQ(512 + 128, with_private.CacheBytesPerThread(4));
  EXPECT_EQ(128 + 64, with_private.CacheBytesPerThread(16));
}

TEST(CpuGroupsTest, ALargeCacheHasSeveralGroups) {
  std::vector<CpuGroups::Cpu> cpus;
  for (int64_t cpu = 0; cpu != 20; ++cpu) {
    cpus.push_back({.id = cpu, .core = cpu});
  }
  const CpuGroups groups{cpus, 3000};
  EXPECT_EQ(3, groups.Count());
  EXPECT_EQ(7, groups.Cores());
  EXPECT_EQ(1000, groups.CacheBytes());
  ExpectSeat(groups, 0, 0, 0, 7);
  ExpectSeat(groups, 6, 0, 6, 7);
  ExpectSeat(groups, 7, 1, 0, 7);
  ExpectSeat(groups, 14, 2, 0, 6);
  ExpectSeat(groups, 19, 2, 5, 6);
}

TEST(CpuGroupsTest, SomeCpusOfEveryCache) {
  const CpuGroups groups{{{.id = 5, .core = 1, .cache = 0},
                          {.id = 9, .core = 9, .cache = 8},
                          {.id = 1, .core = 1, .cache = 0}},
                         100};
  EXPECT_EQ(2, groups.Count());
  EXPECT_EQ(1, groups.Cores());
  ExpectSeat(groups, 1, 0, 0, 2);
  ExpectSeat(groups, 5, 0, 1, 2);
  ExpectSeat(groups, 9, 1, 0, 1);
}

TEST(CpuGroupsTest, AnUnknownCpuAlwaysHasTheSameSeat) {
  const CpuGroups groups{
    {{.id = 0, .core = 0, .cache = 0}, {.id = 1, .core = 1, .cache = 1}}, 100};
  const auto seat = groups.SeatOf(77);
  EXPECT_LT(seat.group, groups.Count());
  EXPECT_LT(seat.seat, seat.seats);
  ExpectSeat(groups, 77, seat.group, seat.seat, seat.seats);
}

TEST(CpuGroupsTest, ThisProcessHasASeat) {
  const auto& groups = CpuGroups::OfProcess();
  EXPECT_GT(groups.CacheBytes(), 0);
  EXPECT_LE(groups.Cores(), CpuGroups::kMostCores);
  EXPECT_LE(groups.Count(),
            std::max<size_t>(std::thread::hardware_concurrency(), 1));
  const auto seat = groups.CurrentSeat();
  EXPECT_LT(seat.group, groups.Count());
  EXPECT_LT(seat.seat, seat.seats);
}

}  // namespace
