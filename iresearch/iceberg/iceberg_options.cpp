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
#include <absl/strings/str_split.h>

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

struct Option {
  std::string_view name;
  LogicalTypeId type;
  bool of_snapshot = false;
};

constexpr Option kOptions[] = {
  {kMovedPaths, LogicalTypeId::BOOLEAN},
  {kCompression, LogicalTypeId::VARCHAR},
  {kVersion, LogicalTypeId::ANY},
  {kVersionNames, LogicalTypeId::VARCHAR},
  {kSnapshotTime, LogicalTypeId::ANY, true},
  {kSnapshotId, LogicalTypeId::UBIGINT, true},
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

void IcebergOptions::AddTo(TypedKwargs& parameters, bool snapshots) {
  for (const auto& option : kOptions) {
    if (snapshots || !option.of_snapshot) {
      parameters.Add(Identifier{option.name}, LogicalType{option.type});
    }
  }
}

bool IcebergOptions::Takes(std::string_view name) {
  return absl::c_any_of(
    kOptions, [&](const Option& option) { return option.name == name; });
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
    if (name == kMovedPaths) {
      allow_moved_paths = BooleanValue::Get(value);
    } else if (name == kCompression) {
      metadata_compression_codec = StringValue::Get(value);
    } else if (name == kVersion) {
      table_version = value.ToString();
      version_explicitly_set = true;
    } else if (name == kVersionNames) {
      version_name_format = VersionNames(value);
    } else if (!snapshot_lookup.IsLatest()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Can't use 'snapshot_from_id' in combination "
                              "with 'snapshot_from_timestamp'"));
    } else if (name == kSnapshotId) {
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
