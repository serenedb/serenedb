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

#include <duckdb_versions/storage_version.hpp>
#include <string_view>

namespace irs {

struct StorageVersions {
  duckdb::StorageVersion written = duckdb::StorageVersion::SDB_LATEST;
  duckdb::StorageVersion oldest = duckdb::SDB_VERSION_LOWER;
  duckdb::StorageVersion newest = duckdb::SDB_VERSION_UPPER;
};

inline bool Readable(const StorageVersions& build,
                     duckdb::StorageVersion version) noexcept {
  return build.oldest <= version && version <= build.newest;
}

[[noreturn]] void RefuseStorageVersion(const StorageVersions& build,
                                       std::string_view what,
                                       duckdb::StorageVersion version);

inline void CheckStorageVersion(const StorageVersions& build,
                                std::string_view what,
                                duckdb::StorageVersion version) {
  if (!Readable(build, version)) [[unlikely]] {
    RefuseStorageVersion(build, what, version);
  }
}

}  // namespace irs
