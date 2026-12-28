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

#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs {

class CpuGroups {
 public:
  static constexpr size_t kMostCores = 8;

  struct Cpu {
    int64_t id = 0;
    int64_t core = 0;
    int64_t cache = 0;
  };
  struct Seat {
    size_t group = 0;
    size_t seat = 0;
    size_t seats = 1;
  };

  CpuGroups(std::vector<Cpu> cpus, size_t cache_bytes);

  static const CpuGroups& OfProcess();

  size_t Count() const { return _count; }
  size_t Cores() const { return _cores; }
  size_t CacheBytes() const { return _cache_bytes; }
  size_t CacheBytesPerThread(size_t threads) const {
    return std::min(threads, _count) * _cache_bytes / threads;
  }
  size_t LeastCacheBytesPerThread(size_t threads) const {
    return _cache_bytes / std::max(std::min(threads, _cores), threads / _count);
  }
  bool ShareCores(size_t threads) const { return threads > _count * _cores; }
  bool ShareCaches(size_t threads) const { return threads > _count; }

  Seat SeatOf(int64_t cpu) const;
  Seat CurrentSeat() const;

 private:
  void AddCache(std::span<const Cpu> cpus, size_t bytes);

  containers::FlatHashMap<int64_t, Seat> _seats;
  size_t _count = 0;
  size_t _cores = 1;
  size_t _cache_bytes;
};

}  // namespace irs
