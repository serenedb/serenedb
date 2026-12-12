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

#include "iresearch/index/storage_versions.hpp"

#include <absl/strings/str_cat.h>

#include <iresearch/storage/storage_info.hpp>
#include <string>
#include <utility>

#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

std::string VersionName(duckdb::StorageVersion version) {
  return version < duckdb::StorageVersion::SDB_V1
           ? absl::StrCat(std::to_underlying(version))
           : absl::StrCat("sdb_v", duckdb::SereneDBVersionNumber(version));
}

}  // namespace

StorageVersions& BuildVersions() {
  static StorageVersions gVersions;
  return gVersions;
}

void CheckStorageVersion(absl::FunctionRef<std::string()> what,
                         duckdb::StorageVersion version) {
  const auto& build = BuildVersions();
  if (build.oldest <= version && version <= build.newest) {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(what(), " has storage version ", VersionName(version),
            ", and this build reads storage versions ",
            VersionName(build.oldest), " through ", VersionName(build.newest)));
}

}  // namespace irs
