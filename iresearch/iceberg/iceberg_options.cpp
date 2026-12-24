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

#include "iresearch/iceberg/iceberg_options.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_split.h>

#include <string_view>
#include <vector>

#include "iresearch/common/types/value.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kMovedPaths = "allow_moved_paths";
constexpr std::string_view kCompression = "metadata_compression_codec";
constexpr std::string_view kVersion = "version";
constexpr std::string_view kVersionNames = "version_name_format";
constexpr std::string_view kSnapshotId = "snapshot_from_id";
constexpr std::string_view kSnapshotTime = "snapshot_from_timestamp";

constexpr std::string_view kNames[] = {
  kMovedPaths, kCompression, kVersion, kVersionNames, kSnapshotId, kSnapshotTime,
};

std::string VersionNames(const Value& value) {
  const auto& format = StringValue::Get(value);
  const std::vector<std::string_view> parts = absl::StrSplit(format, "%s");
  if (parts.size() != 3) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("'version_name_format' has to contain two "
                            "occurrences of '%s' in it, found ",
                            parts.size() - 1));
  }
  return format;
}

}  // namespace

bool IcebergOptions::Takes(const Identifier& name) {
  return absl::c_any_of(kNames, [&](std::string_view known) {
    return absl::EqualsIgnoreCase(name, known);
  });
}

IcebergOptions::IcebergOptions(const named_argument_map_t& given) {
  for (const auto& [name, value] : given) {
    if (!Takes(name)) {
      continue;
    }
    if (value.IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("option '", name, "' cannot be NULL"));
    }
    if (absl::EqualsIgnoreCase(name, kMovedPaths)) {
      allow_moved_paths = BooleanValue::Get(value);
    } else if (absl::EqualsIgnoreCase(name, kCompression)) {
      metadata_compression_codec = StringValue::Get(value);
    } else if (absl::EqualsIgnoreCase(name, kVersion)) {
      table_version = value.ToString();
      version_explicitly_set = true;
    } else if (absl::EqualsIgnoreCase(name, kVersionNames)) {
      version_name_format = VersionNames(value);
    } else if (!snapshot_lookup.IsLatest()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Can't use 'snapshot_from_id' in combination "
                              "with 'snapshot_from_timestamp'"));
    } else if (absl::EqualsIgnoreCase(name, kSnapshotId)) {
      snapshot_lookup =
        IcebergSnapshotLookup::FromSnapshotId(value.GetValue<uint64_t>());
    } else {
      snapshot_lookup = IcebergSnapshotLookup::FromTimestamp(
        value.DefaultCastAs(LogicalType::TIMESTAMP_MS)
          .GetValue<timestamp_ms_t>());
    }
  }
}

}  // namespace duckdb
