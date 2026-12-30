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

#include "iresearch/utils/system/cpu_groups.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <sched.h>

#include <algorithm>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>

#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/system/cache_sizes.hpp"
#include "iresearch/utils/system/number_of_cores.hpp"
#include "iresearch/utils/system/whole_file.hpp"

namespace irs {
namespace {

std::string ReadLine(const std::string& path) {
  auto text = ReadFile(path).value_or(std::string{});
  absl::StripAsciiWhitespace(&text);
  return text;
}

int64_t FirstCpu(std::string_view cpus, int64_t unknown) {
  int64_t cpu = 0;
  const auto first = cpus.substr(0, cpus.find_first_not_of("0123456789"));
  return absl::SimpleAtoi(first, &cpu) ? cpu : unknown;
}

size_t CountCpus(std::string_view cpus) {
  size_t count = 0;
  for (const std::string_view range :
       absl::StrSplit(cpus, ',', absl::SkipEmpty())) {
    const std::pair<std::string_view, std::string_view> ends =
      absl::StrSplit(range, absl::MaxSplits('-', 1));
    size_t first = 0;
    size_t last = 0;
    if (absl::SimpleAtoi(ends.first, &first)) {
      count += absl::SimpleAtoi(ends.second, &last) ? last - first + 1 : 1;
    }
  }
  return count;
}

struct CacheLevel {
  std::string directory;
  size_t bytes = 0;
  size_t cpus = 0;
};

std::vector<CacheLevel> CachesOfCpu(std::string_view cpu) {
  constexpr size_t kInKilobytes = 1024;
  std::vector<CacheLevel> levels;
  for (size_t index = 0;; ++index) {
    CacheLevel level{.directory = absl::StrCat("cache/index", index, "/")};
    const auto directory = absl::StrCat(cpu, level.directory);
    const auto type = ReadLine(directory + "type");
    if (type.empty()) {
      return levels;
    }
    const auto size = ReadLine(directory + "size");
    if (type == "Unified" &&
        absl::SimpleAtoi(absl::StripSuffix(size, "K"), &level.bytes)) {
      level.bytes *= kInKilobytes;
      level.cpus =
        std::max(CountCpus(ReadLine(directory + "shared_cpu_list")), size_t{1});
      levels.push_back(std::move(level));
    }
  }
}

std::string DirectoryOf(int64_t cpu) {
  return absl::StrCat("/sys/devices/system/cpu/cpu", cpu, "/");
}

CpuGroups ReadCpuGroups() {
  std::vector<CpuGroups::Cpu> cpus;
  for (const int64_t cpu : CpusOfAffinity()) {
    cpus.push_back({.id = cpu, .core = cpu});
  }
  const auto levels = CachesOfCpu(DirectoryOf(cpus.front().id));
  if (levels.empty()) {
    return {std::move(cpus), kCacheOfCore * CountCoresOfAffinity()};
  }
  const auto& last = levels.back();
  for (auto& cpu : cpus) {
    const auto directory = DirectoryOf(cpu.id);
    cpu.core =
      FirstCpu(ReadLine(directory + "topology/thread_siblings_list"), cpu.id);
    cpu.cache =
      FirstCpu(ReadLine(directory + last.directory + "shared_cpu_list"), 0);
  }
  const auto bytes = absl::c_accumulate(
    levels, size_t{0}, [&](size_t sum, const CacheLevel& level) {
      return sum + level.bytes * last.cpus / level.cpus;
    });
  return {std::move(cpus), bytes};
}

}  // namespace

CpuGroups::CpuGroups(std::vector<Cpu> cpus, size_t cache_bytes)
  : _cache_bytes{cache_bytes} {
  absl::c_sort(cpus, [](const Cpu& lhs, const Cpu& rhs) {
    return std::tie(lhs.cache, lhs.core, lhs.id) <
           std::tie(rhs.cache, rhs.core, rhs.id);
  });
  for (auto begin = cpus.begin(); begin != cpus.end();) {
    const auto end = std::find_if(begin, cpus.end(), [&](const Cpu& cpu) {
      return cpu.cache != begin->cache;
    });
    AddCache({begin, end}, cache_bytes);
    begin = end;
  }
}

void CpuGroups::AddCache(std::span<const Cpu> cpus, size_t bytes) {
  std::vector<size_t> cores(cpus.size());
  for (size_t i = 1; i != cpus.size(); ++i) {
    cores[i] = cores[i - 1] + (cpus[i].core != cpus[i - 1].core);
  }
  const size_t core_count = cores.back() + 1;
  const size_t groups = math::DivCeil64(core_count, kMostCores);
  const auto group_of = [&](size_t i) {
    return cores[i] * groups / core_count;
  };
  for (size_t begin = 0; begin != cpus.size();) {
    size_t end = begin + 1;
    while (end != cpus.size() && group_of(end) == group_of(begin)) {
      ++end;
    }
    for (size_t i = begin; i != end; ++i) {
      _seats.emplace(cpus[i].id, Seat{_count, i - begin, end - begin});
    }
    _cores = std::max(_cores, cores[end - 1] - cores[begin] + 1);
    ++_count;
    begin = end;
  }
  _cache_bytes = std::min(_cache_bytes, bytes / groups);
}

const CpuGroups& CpuGroups::OfProcess() {
  static const CpuGroups kGroups = ReadCpuGroups();
  return kGroups;
}

CpuGroups::Seat CpuGroups::SeatOf(int64_t cpu) const {
  if (const auto it = _seats.find(cpu); it != _seats.end()) {
    return it->second;
  }
  const size_t thread = absl::HashOf(std::this_thread::get_id());
  return {thread % _count, thread / _count % _cores, _cores};
}

CpuGroups::Seat CpuGroups::CurrentSeat() const {
#ifdef __linux__
  return SeatOf(sched_getcpu());
#else
  return SeatOf(-1);
#endif
}

}  // namespace irs
