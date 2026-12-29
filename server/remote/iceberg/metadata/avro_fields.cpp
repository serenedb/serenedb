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

#include "server/remote/iceberg/metadata/avro_fields.hpp"

#include <absl/strings/str_cat.h>

#include <string>
#include <utility>

namespace duckdb {
namespace {

using Field = IcebergAvroField;
using Missing = IcebergMissingField;

Field Required(int32_t id, Identifier name, LogicalType type,
               Missing missing = Missing::Fails) {
  return {
    .id = id,
    .name = std::move(name),
    .type = std::move(type),
    .nullable = false,
    .missing = missing,
    .children = {},
  };
}

Field Optional(int32_t id, Identifier name, LogicalType type) {
  return {
    .id = id,
    .name = std::move(name),
    .type = std::move(type),
    .nullable = true,
    .missing = Missing::IsNull,
    .children = {},
  };
}

Field Struct(int32_t id, Identifier name, std::vector<Field> children) {
  child_list_t<LogicalType> types;
  types.reserve(children.size());
  for (const auto& child : children) {
    types.emplace_back(child.name, child.type);
  }
  auto field =
    Required(id, std::move(name), LogicalType::STRUCT(std::move(types)));
  field.children = std::move(children);
  return field;
}

Field List(int32_t id, Identifier name, Field element) {
  auto field = Optional(id, std::move(name), LogicalType::LIST(element.type));
  field.children.push_back(std::move(element));
  return field;
}

Field Map(int32_t id, Identifier name, int32_t key_id, int32_t value_id,
          const LogicalType& value) {
  auto field = Optional(id, std::move(name),
                        LogicalType::MAP(LogicalType::INTEGER, value));
  field.children.reserve(2);
  field.children.push_back(Required(key_id, "key", LogicalType::INTEGER));
  field.children.push_back(Required(value_id, "value", value));
  return field;
}

Field Partition(LogicalType type) {
  return Required(102, "partition", std::move(type));
}

Field Partition(std::vector<Field> children) {
  return Struct(102, "partition", std::move(children));
}

}  // namespace

IcebergAvroField PartitionFieldToRead(
  const std::map<idx_t, LogicalType>& types_by_id) {
  if (types_by_id.empty()) {
    return Partition(LogicalType{LogicalType::SQLNULL});
  }
  std::vector<Field> children;
  children.reserve(types_by_id.size());
  for (const auto& [id, type] : types_by_id) {
    children.push_back(
      Optional(static_cast<int32_t>(id), absl::StrCat("r", id), type));
  }
  return Partition(std::move(children));
}

IcebergAvroField PartitionFieldToWrite(
  std::span<const IcebergTypedPartitionField> fields) {
  if (fields.empty()) {
    return Partition(LogicalType::STRUCT(
      {{"__duckdb_empty_struct_marker", LogicalType::INTEGER}}));
  }
  std::vector<Field> children;
  children.reserve(fields.size());
  for (const auto& [field, source_type] : fields) {
    children.push_back(
      Optional(static_cast<int32_t>(field.partition_field_id),
               field.GetPartitionSpecFieldName(),
               field.transform.GetSerializedType(source_type)));
  }
  return Partition(std::move(children));
}

std::vector<IcebergAvroField> ManifestFields(int32_t format_version,
                                             IcebergAvroField partition) {
  std::vector<Field> file{
    Required(100, "file_path", LogicalType::VARCHAR),
    Required(101, "file_format", LogicalType::VARCHAR),
    std::move(partition),
    Required(103, "record_count", LogicalType::BIGINT),
    Required(104, "file_size_in_bytes", LogicalType::BIGINT),
    Map(108, "column_sizes", 117, 118, LogicalType::BIGINT),
    Map(109, "value_counts", 119, 120, LogicalType::BIGINT),
    Map(110, "null_value_counts", 121, 122, LogicalType::BIGINT),
    Map(137, "nan_value_counts", 138, 139, LogicalType::BIGINT),
    Map(125, "lower_bounds", 126, 127, LogicalType::BLOB),
    Map(128, "upper_bounds", 129, 130, LogicalType::BLOB),
    List(132, "split_offsets", Required(133, "list", LogicalType::BIGINT)),
    List(135, "equality_ids", Required(136, "list", LogicalType::INTEGER)),
    Optional(140, "sort_order_id", LogicalType::INTEGER),
  };
  if (format_version >= kIcebergV2) {
    file.push_back(
      Required(134, "content", LogicalType::INTEGER, Missing::IsNull));
    file.push_back(Optional(143, "referenced_data_file", LogicalType::VARCHAR));
  }
  if (format_version >= kIcebergV3) {
    file.push_back(Optional(142, "first_row_id", LogicalType::BIGINT));
    file.push_back(Optional(144, "content_offset", LogicalType::BIGINT));
    file.push_back(Optional(145, "content_size_in_bytes", LogicalType::BIGINT));
  }
  return {
    Required(0, "status", LogicalType::INTEGER),
    Optional(1, "snapshot_id", LogicalType::BIGINT),
    Optional(3, "sequence_number", LogicalType::BIGINT),
    Optional(4, "file_sequence_number", LogicalType::BIGINT),
    Struct(2, "data_file", std::move(file)),
  };
}

std::vector<IcebergAvroField> ManifestListFields(int32_t format_version) {
  const auto count = [&](int32_t id, const char* name,
                         const LogicalType& type) {
    return format_version < kIcebergV2
             ? Optional(id, name, type)
             : Required(id, name, type, Missing::IsNull);
  };
  std::vector<Field> fields{
    Required(500, "manifest_path", LogicalType::VARCHAR),
    Required(501, "manifest_length", LogicalType::BIGINT),
    Required(502, "partition_spec_id", LogicalType::INTEGER),
    Required(503, "added_snapshot_id", LogicalType::BIGINT),
    count(504, "added_files_count", LogicalType::INTEGER),
    count(505, "existing_files_count", LogicalType::INTEGER),
    count(506, "deleted_files_count", LogicalType::INTEGER),
    count(512, "added_rows_count", LogicalType::BIGINT),
    count(513, "existing_rows_count", LogicalType::BIGINT),
    count(514, "deleted_rows_count", LogicalType::BIGINT),
    List(507, "partitions",
         Struct(508, "list",
                {
                  Required(509, "contains_null", LogicalType::BOOLEAN,
                           Missing::IsNull),
                  Optional(518, "contains_nan", LogicalType::BOOLEAN),
                  Optional(510, "lower_bound", LogicalType::BLOB),
                  Optional(511, "upper_bound", LogicalType::BLOB),
                })),
  };
  if (format_version >= kIcebergV2) {
    fields.push_back(
      Required(517, "content", LogicalType::INTEGER, Missing::IsZero));
    fields.push_back(
      Required(515, "sequence_number", LogicalType::BIGINT, Missing::IsZero));
    fields.push_back(Required(516, "min_sequence_number", LogicalType::BIGINT,
                              Missing::IsZero));
  }
  if (format_version >= kIcebergV3) {
    fields.push_back(Optional(520, "first_row_id", LogicalType::BIGINT));
  }
  return fields;
}

}  // namespace duckdb
