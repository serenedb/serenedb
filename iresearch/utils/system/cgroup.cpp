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

#include "iresearch/utils/system/cgroup.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/system/whole_file.hpp"

namespace irs {
namespace {

std::vector<std::string> Directories(const CgroupPaths& paths,
                                     std::string_view controller) {
  std::vector<std::string> directories;
  const auto add = [&](std::string_view hierarchy, std::string_view group) {
    group = absl::StripSuffix(group, "/");
    while (!group.empty()) {
      directories.emplace_back(absl::StrCat(hierarchy, group, "/"));
      group = group.substr(0, std::min(group.rfind('/'), group.size() - 1));
    }
    directories.emplace_back(absl::StrCat(hierarchy, "/"));
  };
  const auto membership = ReadFile(paths.membership).value_or(std::string{});
  for (const std::string_view line :
       absl::StrSplit(membership, '\n', absl::SkipEmpty())) {
    const std::vector<std::string_view> fields =
      absl::StrSplit(line, absl::MaxSplits(':', 2));
    if (fields.size() != 3) {
      continue;
    }
    const auto controllers = fields[1];
    if (controllers.empty()) {
      add(paths.mount, fields[2]);
      continue;
    }
    const std::vector<std::string_view> names =
      absl::StrSplit(controllers, ',');
    if (!absl::c_contains(names, controller)) {
      continue;
    }
    add(absl::StrCat(paths.mount, "/", controller), fields[2]);
    if (names.size() > 1) {
      add(absl::StrCat(paths.mount, "/", controllers), fields[2]);
    }
  }
  return directories;
}

int64_t ParseLimit(std::string_view text) {
  int64_t limit = 0;
  return absl::SimpleAtoi(text, &limit) ? std::max<int64_t>(limit, 0) : 0;
}

int64_t ReadLimit(const std::string& path) {
  const auto text = ReadFile(path);
  return text ? ParseLimit(*text) : 0;
}

int64_t Tightest(int64_t lhs, int64_t rhs) {
  return lhs && rhs ? std::min(lhs, rhs) : std::max(lhs, rhs);
}

int64_t QuotaCores(int64_t quota, int64_t period) {
  return quota && period ? (quota - 1) / period + 1 : 0;
}

int64_t UnifiedQuotaCores(const std::string& directory) {
  const auto text = ReadFile(absl::StrCat(directory, "cpu.max"));
  if (!text) {
    return 0;
  }
  const std::pair<std::string_view, std::string_view> limit =
    absl::StrSplit(*text, absl::MaxSplits(' ', 1));
  return QuotaCores(ParseLimit(limit.first), ParseLimit(limit.second));
}

}  // namespace

int64_t CgroupCpuQuota(const CgroupPaths& paths) {
  int64_t cores = 0;
  for (const auto& directory : Directories(paths, "cpu")) {
    cores = Tightest(cores, UnifiedQuotaCores(directory));
    cores = Tightest(
      cores,
      QuotaCores(ReadLimit(absl::StrCat(directory, "cpu.cfs_quota_us")),
                 ReadLimit(absl::StrCat(directory, "cpu.cfs_period_us"))));
  }
  return cores;
}

int64_t CgroupMemoryLimit(const CgroupPaths& paths) {
  int64_t bytes = 0;
  for (const auto& directory : Directories(paths, "memory")) {
    bytes = Tightest(bytes, ReadLimit(absl::StrCat(directory, "memory.max")));
    bytes = Tightest(
      bytes, ReadLimit(absl::StrCat(directory, "memory.limit_in_bytes")));
  }
  return bytes;
}

}  // namespace irs
