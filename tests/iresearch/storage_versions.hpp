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

#include <cstdint>
#include <iresearch/storage/versions/storage_version.hpp>
#include <string_view>
#include <utility>

#include "iresearch/index/storage_versions.hpp"

namespace tests {

inline duckdb::StorageVersion SdbVersion(uint64_t n) {
  return static_cast<duckdb::StorageVersion>(
    static_cast<uint64_t>(duckdb::StorageVersion::SDB_V1) + n - 1);
}

class FakeBuild final {
 public:
  FakeBuild(uint64_t written, uint64_t oldest, uint64_t newest)
    : _real{
        std::exchange(irs::BuildVersions(), irs::StorageVersions{
                                              .written = SdbVersion(written),
                                              .oldest = SdbVersion(oldest),
                                              .newest = SdbVersion(newest),
                                            })} {}
  ~FakeBuild() { irs::BuildVersions() = _real; }

  FakeBuild(const FakeBuild&) = delete;
  FakeBuild& operator=(const FakeBuild&) = delete;

 private:
  irs::StorageVersions _real;
};

struct VersionCase {
  std::string_view name;
  uint64_t data = 0;
  uint64_t written = 0;
  uint64_t oldest = 0;
  uint64_t newest = 0;
  bool reads = false;
};

inline constexpr VersionCase kVersionCases[] = {
  {"a build reads its own version", 1, 1, 1, 1, true},
  {"a newer build reads its own version", 2, 2, 2, 2, true},
  {"an older build reads a newer compatible version", 2, 1, 1, 2, true},
  {"an older build refuses a newer incompatible version", 2, 1, 1, 1, false},
  {"an older build refuses a version two ahead", 3, 1, 1, 2, false},
  {"a newer build reads an older compatible version", 1, 2, 1, 2, true},
  {"a newer build refuses an older incompatible version", 1, 2, 2, 2, false},
  {"a newer build reads a version two behind", 1, 3, 1, 3, true},
  {"a newer build refuses a version two behind", 1, 3, 2, 3, false},
};

}  // namespace tests
