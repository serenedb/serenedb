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
#include <string>
#include <string_view>

#include "iresearch/common/named_parameter_map.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/iceberg/planning/snapshot/iceberg_snapshot_lookup.hpp"

namespace duckdb {

inline constexpr int32_t kIcebergV2 = 2;
inline constexpr int32_t kIcebergV3 = 3;
inline constexpr int32_t kNoPartitionField = 999;
inline constexpr int32_t MAX_ICEBERG_FORMAT_VERSION = kIcebergV3;
inline constexpr const char* UNKNOWN_TABLE_VERSION = "?";
inline constexpr const char* DEFAULT_VERSION_HINT_FILE = "version-hint.text";

struct IcebergOptions {
  IcebergOptions() = default;
  explicit IcebergOptions(const named_argument_map_t& given);

  static void AddTo(TypedKwargs& parameters, bool snapshots);
  static bool Takes(std::string_view name);

  std::string metadata_compression_codec = "none";
  std::string table_version = UNKNOWN_TABLE_VERSION;
  std::string version_name_format = "v%s%s.metadata.json,%s%s.metadata.json";
  IcebergSnapshotLookup snapshot_lookup = IcebergSnapshotLookup::FromLatest();
  bool allow_moved_paths = false;
  bool version_explicitly_set = false;
};

}  // namespace duckdb
