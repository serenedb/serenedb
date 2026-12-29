////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/remote/iceberg/planning/metadata_io/avro_multi_file_reader.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/table_schema.hpp"
#include "server/remote/iceberg/planning/metadata_io/avro_multi_file_list.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_list_reader.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_reader.hpp"
#include "server/remote/iceberg/rest/schema.hpp"
#include "server/remote/iceberg/utils.hpp"

namespace duckdb {

std::unique_ptr<MultiFileReader> IcebergAvroMultiFileReader::CreateInstance(
  const BoundTableFunction& table) {
  return std::make_unique<IcebergAvroMultiFileReader>(table.function_info);
}

static std::optional<int32_t> TryGetMetadataInt(
  const InsertionOrderPreservingMap<Value>& metadata, const std::string& key) {
  auto entry = metadata.find(key);
  if (entry == metadata.end()) {
    return std::nullopt;
  }
  const auto text = entry->second.GetValue<std::string>();
  int32_t value = 0;
  if (fast_float::from_chars_advanced(
        text.data(), text.data() + text.size(), value,
        fast_float::parse_options{fast_float::chars_format::allow_leading_plus |
                                  fast_float::chars_format::skip_white_space})
        .ec != std::errc{}) {
    return std::nullopt;
  }
  return value;
}

static std::optional<std::string> TryGetMetadataString(
  const InsertionOrderPreservingMap<Value>& metadata, const std::string& key) {
  auto entry = metadata.find(key);
  if (entry == metadata.end()) {
    return std::nullopt;
  }
  return entry->second.GetValue<std::string>();
}

static std::string ManifestMetadataErrorPrefix(const std::string& path) {
  if (path.empty()) {
    return "Manifest";
  }
  return absl::StrCat("Manifest '", path, "'");
}

static int32_t GetRequiredMetadataInt(
  const InsertionOrderPreservingMap<Value>& metadata, const std::string& key,
  const std::string& path) {
  auto value = TryGetMetadataInt(metadata, key);
  if (!value) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(ManifestMetadataErrorPrefix(path),
              " is missing required Avro key-value metadata field '", key,
              "'"));
  }
  return *value;
}

static std::string GetRequiredMetadataString(
  const InsertionOrderPreservingMap<Value>& metadata, const std::string& key,
  const std::string& path) {
  auto value = TryGetMetadataString(metadata, key);
  if (!value) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(ManifestMetadataErrorPrefix(path),
              " is missing required Avro key-value metadata field '", key,
              "'"));
  }
  return *value;
}

static std::optional<int32_t> TryParseSchemaIdFromSchemaJson(
  const std::string& schema_json) {
  JSONParseError error;
  auto doc =
    JSONDocument::TryParse(schema_json.c_str(), schema_json.size(), error);
  if (!doc) {
    return std::nullopt;
  }
  auto root = doc->GetRoot();
  if (!root.IsValid()) {
    return std::nullopt;
  }
  auto schema_id_val = root.GetMember("schema-id");
  if (!schema_id_val.IsInteger()) {
    return std::nullopt;
  }
  return static_cast<int32_t>(schema_id_val.GetType() ==
                                  JSONValueType::SIGNED_INTEGER
                                ? schema_id_val.GetSignedInteger()
                                : schema_id_val.GetUnsignedInteger());
}

static IcebergManifestMetadata ParseManifestMetadata(
  const InsertionOrderPreservingMap<Value>& metadata, const std::string& path) {
  auto schema_id = TryGetMetadataInt(metadata, "schema-id");
  if (!schema_id) {
    auto schema_json = GetRequiredMetadataString(metadata, "schema", path);
    schema_id = TryParseSchemaIdFromSchemaJson(schema_json);
    if (!schema_id) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(ManifestMetadataErrorPrefix(path),
                " is missing required Avro key-value metadata field "
                "'schema-id' and its 'schema' JSON does not contain one"));
    }
  }

  auto partition_spec_id =
    GetRequiredMetadataInt(metadata, "partition-spec-id", path);
  auto format_version =
    GetRequiredMetadataInt(metadata, "format-version", path);

  IcebergManifestContentType content = IcebergManifestContentType::DATA;
  auto content_str = TryGetMetadataString(metadata, "content");
  if (content_str) {
    if (*content_str == "data") {
      content = IcebergManifestContentType::DATA;
    } else if (*content_str == "deletes") {
      content = IcebergManifestContentType::DELETE;
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(ManifestMetadataErrorPrefix(path),
                              " has invalid Avro key-value metadata content '",
                              *content_str, "'"));
    }
  } else if (format_version > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(ManifestMetadataErrorPrefix(path),
              " has invalid Avro key-value metadata, content is missing"));
  }
  return IcebergManifestMetadata(*schema_id, partition_spec_id, format_version,
                                 content);
}

namespace manifest_list {

static MultiFileColumnDefinition CreateManifestFilePartitionsColumn() {
  MultiFileColumnDefinition partitions("partitions",
                                       IcebergManifestList::FieldSummaryType());
  partitions.identifier = Value::INTEGER(PARTITIONS);
  partitions.default_expression =
    ConstantExpression::FromValue(Value(partitions.type));

  MultiFileColumnDefinition field_summary(
    "field_summary", ListType::GetChildType(partitions.type));
  field_summary.identifier = Value::INTEGER(PARTITIONS_ELEMENT);

  //! contains_null - required; map a missing field to NULL so ReadChunk can
  //! validate it
  field_summary.children.emplace_back("contains_null", LogicalType::BOOLEAN);
  field_summary.children.back().identifier =
    Value::INTEGER(FIELD_SUMMARY_CONTAINS_NULL);
  field_summary.children.back().default_expression =
    ConstantExpression::FromValue(Value(LogicalType::BOOLEAN));

  //! contains_nan - optional
  field_summary.children.emplace_back("contains_nan", LogicalType::BOOLEAN);
  field_summary.children.back().identifier =
    Value::INTEGER(FIELD_SUMMARY_CONTAINS_NAN);
  field_summary.children.back().default_expression =
    ConstantExpression::FromValue(Value(LogicalType::BOOLEAN));

  //! lower_bound - optional
  field_summary.children.emplace_back("lower_bound", LogicalType::BLOB);
  field_summary.children.back().identifier =
    Value::INTEGER(FIELD_SUMMARY_LOWER_BOUND);
  field_summary.children.back().default_expression =
    ConstantExpression::FromValue(Value(LogicalType::BLOB));

  //! upper_bound - optional
  field_summary.children.emplace_back("upper_bound", LogicalType::BLOB);
  field_summary.children.back().identifier =
    Value::INTEGER(FIELD_SUMMARY_UPPER_BOUND);
  field_summary.children.back().default_expression =
    ConstantExpression::FromValue(Value(LogicalType::BLOB));

  partitions.children.push_back(field_summary);
  return partitions;
}

static std::vector<MultiFileColumnDefinition> BuildManifestListSchema(
  const IcebergTableMetadata& metadata) {
  std::vector<MultiFileColumnDefinition> schema;

  auto& iceberg_version = metadata.iceberg_version;
  // manifest_path (required)
  MultiFileColumnDefinition manifest_path("manifest_path",
                                          LogicalType::VARCHAR);
  manifest_path.identifier = Value::INTEGER(MANIFEST_PATH);
  schema.push_back(manifest_path);

  // manifest_length (required)
  MultiFileColumnDefinition manifest_length("manifest_length",
                                            LogicalType::BIGINT);
  manifest_length.identifier = Value::INTEGER(MANIFEST_LENGTH);
  schema.push_back(manifest_length);

  // partition_spec_id (required)
  MultiFileColumnDefinition partition_spec_id("partition_spec_id",
                                              LogicalType::INTEGER);
  partition_spec_id.identifier = Value::INTEGER(PARTITION_SPEC_ID);
  schema.push_back(partition_spec_id);

  // added_snapshot_id (required)
  MultiFileColumnDefinition added_snapshot_id("added_snapshot_id",
                                              LogicalType::BIGINT);
  added_snapshot_id.identifier = Value::INTEGER(ADDED_SNAPSHOT_ID);
  schema.push_back(added_snapshot_id);

  // added_files_count (optional in V1, required in V2+)
  MultiFileColumnDefinition added_files_count("added_files_count",
                                              LogicalType::INTEGER);
  added_files_count.identifier = Value::INTEGER(ADDED_FILES_COUNT);
  added_files_count.default_expression =
    ConstantExpression::FromValue(Value(added_files_count.type));
  schema.push_back(added_files_count);

  // existing_files_count (optional in V1, required in V2+)
  MultiFileColumnDefinition existing_files_count("existing_files_count",
                                                 LogicalType::INTEGER);
  existing_files_count.identifier = Value::INTEGER(EXISTING_FILES_COUNT);
  existing_files_count.default_expression =
    ConstantExpression::FromValue(Value(existing_files_count.type));
  schema.push_back(existing_files_count);

  // deleted_files_count (optional in V1, required in V2+)
  MultiFileColumnDefinition deleted_files_count("deleted_files_count",
                                                LogicalType::INTEGER);
  deleted_files_count.identifier = Value::INTEGER(DELETED_FILES_COUNT);
  deleted_files_count.default_expression =
    ConstantExpression::FromValue(Value(deleted_files_count.type));
  schema.push_back(deleted_files_count);

  // added_rows_count (optional in V1, required in V2+)
  MultiFileColumnDefinition added_rows_count("added_rows_count",
                                             LogicalType::BIGINT);
  added_rows_count.identifier = Value::INTEGER(ADDED_ROWS_COUNT);
  added_rows_count.default_expression =
    ConstantExpression::FromValue(Value(added_rows_count.type));
  schema.push_back(added_rows_count);

  // existing_rows_count (optional in V1, required in V2+)
  MultiFileColumnDefinition existing_rows_count("existing_rows_count",
                                                LogicalType::BIGINT);
  existing_rows_count.identifier = Value::INTEGER(EXISTING_ROWS_COUNT);
  existing_rows_count.default_expression =
    ConstantExpression::FromValue(Value(existing_rows_count.type));
  schema.push_back(existing_rows_count);

  // deleted_rows_count (optional in V1, required in V2+)
  MultiFileColumnDefinition deleted_rows_count("deleted_rows_count",
                                               LogicalType::BIGINT);
  deleted_rows_count.identifier = Value::INTEGER(DELETED_ROWS_COUNT);
  deleted_rows_count.default_expression =
    ConstantExpression::FromValue(Value(deleted_rows_count.type));
  schema.push_back(deleted_rows_count);

  // partitions (optional in all versions)
  schema.push_back(CreateManifestFilePartitionsColumn());

  // content (v2+, default 0)
  if (iceberg_version >= 2) {
    MultiFileColumnDefinition content("content", LogicalType::INTEGER);
    content.identifier = Value::INTEGER(CONTENT);
    content.default_expression =
      ConstantExpression::FromValue(Value::INTEGER(0));
    schema.push_back(content);
  }

  // sequence_number (v2+, default 0 when reading V1 manifest lists)
  if (iceberg_version >= 2) {
    MultiFileColumnDefinition sequence_number("sequence_number",
                                              LogicalType::BIGINT);
    sequence_number.identifier = Value::INTEGER(SEQUENCE_NUMBER);
    sequence_number.default_expression =
      ConstantExpression::FromValue(Value::BIGINT(0));
    schema.push_back(sequence_number);
  }

  // min_sequence_number (v2+, default 0)
  if (iceberg_version >= 2) {
    MultiFileColumnDefinition min_sequence_number("min_sequence_number",
                                                  LogicalType::BIGINT);
    min_sequence_number.identifier = Value::INTEGER(MIN_SEQUENCE_NUMBER);
    min_sequence_number.default_expression =
      ConstantExpression::FromValue(Value::BIGINT(0));
    schema.push_back(min_sequence_number);
  }

  // first_row_id (optional in V3+)
  if (iceberg_version >= 3) {
    MultiFileColumnDefinition first_row_id("first_row_id", LogicalType::BIGINT);
    first_row_id.identifier = Value::INTEGER(FIRST_ROW_ID);
    first_row_id.default_expression =
      ConstantExpression::FromValue(Value(first_row_id.type));
    schema.push_back(first_row_id);
  }
  return schema;
}

}  // namespace manifest_list
namespace manifest_file {

static MultiFileColumnDefinition CreateManifestPartitionColumn(
  const std::map<idx_t, LogicalType>& partition_field_id_to_type,
  const LogicalType& partition_type) {
  MultiFileColumnDefinition partition("partition", partition_type);
  partition.identifier = Value::INTEGER(PARTITION);
  irs::containers::ReserveMore(partition.children,
                               partition_field_id_to_type.size());
  for (auto& it : partition_field_id_to_type) {
    auto partition_field_id = it.first;
    auto& type = it.second;

    MultiFileColumnDefinition partition_field(
      absl::StrCat("r", partition_field_id), type);
    partition_field.identifier = Value::INTEGER(partition_field_id);
    partition_field.default_expression =
      ConstantExpression::FromValue(Value(type));
    partition.children.push_back(std::move(partition_field));
  }
  return partition;
}

static std::vector<MultiFileColumnDefinition> BuildManifestSchema(
  const IcebergSnapshot& snapshot, const IcebergTableMetadata& metadata,
  const std::map<idx_t, LogicalType>& partition_field_id_to_type) {
  std::vector<MultiFileColumnDefinition> schema;

  auto& iceberg_version = metadata.iceberg_version;
  // status (required)
  MultiFileColumnDefinition status("status", LogicalType::INTEGER);
  status.identifier = Value::INTEGER(STATUS);
  schema.push_back(status);

  // snapshot_id (optional)
  MultiFileColumnDefinition snapshot_id("snapshot_id", LogicalType::BIGINT);
  snapshot_id.identifier = Value::INTEGER(SNAPSHOT_ID);
  snapshot_id.default_expression =
    ConstantExpression::FromValue(Value(snapshot_id.type));
  schema.push_back(snapshot_id);

  // sequence_number (optional)
  MultiFileColumnDefinition sequence_number("sequence_number",
                                            LogicalType::BIGINT);
  sequence_number.identifier = Value::INTEGER(SEQUENCE_NUMBER);
  sequence_number.default_expression =
    ConstantExpression::FromValue(Value(sequence_number.type));
  schema.push_back(sequence_number);

  // file_sequence_number (optional)
  MultiFileColumnDefinition file_sequence_number("file_sequence_number",
                                                 LogicalType::BIGINT);
  file_sequence_number.identifier = Value::INTEGER(FILE_SEQUENCE_NUMBER);
  file_sequence_number.default_expression =
    ConstantExpression::FromValue(Value(file_sequence_number.type));
  schema.push_back(file_sequence_number);

  //! Map all the referenced partition spec ids to the partition fields that
  //! *could* be referenced, any missing fields will be NULL
  auto partition_type =
    IcebergDataFile::PartitionStructType(partition_field_id_to_type);

  // data_file
  MultiFileColumnDefinition data_file(
    "data_file", IcebergDataFile::GetType(metadata, partition_type));
  data_file.identifier = Value::INTEGER(DATA_FILE);

  // Add children with their field IDs
  if (iceberg_version >= 2) {
    MultiFileColumnDefinition content("content", LogicalType::INTEGER);
    content.identifier = Value::INTEGER(CONTENT);
    //! Preserve missing content as NULL. ManifestReader applies the V1 default
    //! and validates V2+ manifests.
    content.default_expression =
      ConstantExpression::FromValue(Value(content.type));
    data_file.children.push_back(content);
  }

  MultiFileColumnDefinition file_path("file_path", LogicalType::VARCHAR);
  file_path.identifier = Value::INTEGER(FILE_PATH);
  data_file.children.push_back(file_path);

  MultiFileColumnDefinition file_format("file_format", LogicalType::VARCHAR);
  file_format.identifier = Value::INTEGER(FILE_FORMAT);
  data_file.children.push_back(file_format);

  data_file.children.push_back(
    CreateManifestPartitionColumn(partition_field_id_to_type, partition_type));

  MultiFileColumnDefinition record_count("record_count", LogicalType::BIGINT);
  record_count.identifier = Value::INTEGER(RECORD_COUNT);
  data_file.children.push_back(record_count);

  MultiFileColumnDefinition file_size_in_bytes("file_size_in_bytes",
                                               LogicalType::BIGINT);
  file_size_in_bytes.identifier = Value::INTEGER(FILE_SIZE_IN_BYTES);
  data_file.children.push_back(file_size_in_bytes);

  // column_sizes
  auto column_sizes_type =
    LogicalType::MAP(LogicalType::INTEGER, LogicalType::BIGINT);
  MultiFileColumnDefinition column_sizes("column_sizes", column_sizes_type);
  column_sizes.identifier = Value::INTEGER(COLUMN_SIZES);
  column_sizes.default_expression =
    ConstantExpression::FromValue(Value(column_sizes_type));
  {
    MultiFileColumnDefinition key("key", MapType::KeyType(column_sizes_type));
    key.identifier = Value::INTEGER(COLUMN_SIZES_KEY);
    column_sizes.children.push_back(key);

    MultiFileColumnDefinition value("value",
                                    MapType::ValueType(column_sizes_type));
    value.identifier = Value::INTEGER(COLUMN_SIZES_VALUE);
    column_sizes.children.push_back(value);
  }
  data_file.children.push_back(column_sizes);

  // value_counts
  auto value_counts_type =
    LogicalType::MAP(LogicalType::INTEGER, LogicalType::BIGINT);
  MultiFileColumnDefinition value_counts("value_counts", value_counts_type);
  value_counts.identifier = Value::INTEGER(VALUE_COUNTS);
  value_counts.default_expression =
    ConstantExpression::FromValue(Value(value_counts_type));
  {
    MultiFileColumnDefinition key("key", MapType::KeyType(value_counts_type));
    key.identifier = Value::INTEGER(VALUE_COUNTS_KEY);
    value_counts.children.push_back(key);

    MultiFileColumnDefinition value("value",
                                    MapType::ValueType(value_counts_type));
    value.identifier = Value::INTEGER(VALUE_COUNTS_VALUE);
    value_counts.children.push_back(value);
  }
  data_file.children.push_back(value_counts);

  // null_value_counts
  auto null_value_counts_type =
    LogicalType::MAP(LogicalType::INTEGER, LogicalType::BIGINT);
  MultiFileColumnDefinition null_value_counts("null_value_counts",
                                              null_value_counts_type);
  null_value_counts.identifier = Value::INTEGER(NULL_VALUE_COUNTS);
  null_value_counts.default_expression =
    ConstantExpression::FromValue(Value(null_value_counts_type));
  {
    MultiFileColumnDefinition key("key",
                                  MapType::KeyType(null_value_counts_type));
    key.identifier = Value::INTEGER(NULL_VALUE_COUNTS_KEY);
    null_value_counts.children.push_back(key);

    MultiFileColumnDefinition value("value",
                                    MapType::ValueType(null_value_counts_type));
    value.identifier = Value::INTEGER(NULL_VALUE_COUNTS_VALUE);
    null_value_counts.children.push_back(value);
  }
  data_file.children.push_back(null_value_counts);

  // nan_value_counts
  auto nan_value_counts_type =
    LogicalType::MAP(LogicalType::INTEGER, LogicalType::BIGINT);
  MultiFileColumnDefinition nan_value_counts("nan_value_counts",
                                             nan_value_counts_type);
  nan_value_counts.identifier = Value::INTEGER(NAN_VALUE_COUNTS);
  nan_value_counts.default_expression =
    ConstantExpression::FromValue(Value(nan_value_counts_type));
  {
    MultiFileColumnDefinition key("key",
                                  MapType::KeyType(nan_value_counts_type));
    key.identifier = Value::INTEGER(NAN_VALUE_COUNTS_KEY);
    nan_value_counts.children.push_back(key);

    MultiFileColumnDefinition value("value",
                                    MapType::ValueType(nan_value_counts_type));
    value.identifier = Value::INTEGER(NAN_VALUE_COUNTS_VALUE);
    nan_value_counts.children.push_back(value);
  }
  data_file.children.push_back(nan_value_counts);

  // lower_bounds
  auto lower_bounds_type =
    LogicalType::MAP(LogicalType::INTEGER, LogicalType::BLOB);
  MultiFileColumnDefinition lower_bounds("lower_bounds", lower_bounds_type);
  lower_bounds.identifier = Value::INTEGER(LOWER_BOUNDS);
  lower_bounds.default_expression =
    ConstantExpression::FromValue(Value(lower_bounds_type));
  {
    MultiFileColumnDefinition key("key", MapType::KeyType(lower_bounds_type));
    key.identifier = Value::INTEGER(LOWER_BOUNDS_KEY);
    lower_bounds.children.push_back(key);

    MultiFileColumnDefinition value("value",
                                    MapType::ValueType(lower_bounds_type));
    value.identifier = Value::INTEGER(LOWER_BOUNDS_VALUE);
    lower_bounds.children.push_back(value);
  }
  data_file.children.push_back(lower_bounds);

  // upper_bounds
  auto upper_bounds_type =
    LogicalType::MAP(LogicalType::INTEGER, LogicalType::BLOB);
  MultiFileColumnDefinition upper_bounds("upper_bounds", upper_bounds_type);
  upper_bounds.identifier = Value::INTEGER(UPPER_BOUNDS);
  upper_bounds.default_expression =
    ConstantExpression::FromValue(Value(upper_bounds_type));
  {
    MultiFileColumnDefinition key("key", MapType::KeyType(upper_bounds_type));
    key.identifier = Value::INTEGER(UPPER_BOUNDS_KEY);
    upper_bounds.children.push_back(key);

    MultiFileColumnDefinition value("value",
                                    MapType::ValueType(upper_bounds_type));
    value.identifier = Value::INTEGER(UPPER_BOUNDS_VALUE);
    upper_bounds.children.push_back(value);
  }
  data_file.children.push_back(upper_bounds);

  // split_offsets - optional
  auto split_offsets_type = LogicalType::LIST(LogicalType::BIGINT);
  MultiFileColumnDefinition split_offsets("split_offsets", split_offsets_type);
  split_offsets.identifier = Value::INTEGER(SPLIT_OFFSETS);
  split_offsets.default_expression =
    ConstantExpression::FromValue(Value(split_offsets.type));
  {
    MultiFileColumnDefinition list("list",
                                   ListType::GetChildType(split_offsets_type));
    list.identifier = Value::INTEGER(SPLIT_OFFSETS_ELEMENT);
    split_offsets.children.push_back(list);
  }
  data_file.children.push_back(split_offsets);

  // equality_ids - optional
  auto equality_ids_type = LogicalType::LIST(LogicalType::INTEGER);
  MultiFileColumnDefinition equality_ids("equality_ids", equality_ids_type);
  equality_ids.identifier = Value::INTEGER(EQUALITY_IDS);
  equality_ids.default_expression =
    ConstantExpression::FromValue(Value(equality_ids.type));
  {
    MultiFileColumnDefinition list("list",
                                   ListType::GetChildType(equality_ids_type));
    list.identifier = Value::INTEGER(EQUALITY_IDS_ELEMENT);
    equality_ids.children.push_back(list);
  }
  data_file.children.push_back(equality_ids);

  // sort_order_id - optional
  MultiFileColumnDefinition sort_order_id("sort_order_id",
                                          LogicalType::INTEGER);
  sort_order_id.identifier = Value::INTEGER(SORT_ORDER_ID);
  sort_order_id.default_expression =
    ConstantExpression::FromValue(Value(sort_order_id.type));
  data_file.children.push_back(sort_order_id);

  // first_row_id
  if (iceberg_version >= 3) {
    MultiFileColumnDefinition first_row_id("first_row_id", LogicalType::BIGINT);
    first_row_id.identifier = Value::INTEGER(FIRST_ROW_ID);
    first_row_id.default_expression =
      ConstantExpression::FromValue(Value(first_row_id.type));
    data_file.children.push_back(first_row_id);
  }

  // referenced_data_file - optional
  if (iceberg_version >= 2) {
    MultiFileColumnDefinition referenced_data_file("referenced_data_file",
                                                   LogicalType::VARCHAR);
    referenced_data_file.identifier = Value::INTEGER(REFERENCED_DATA_FILE);
    referenced_data_file.default_expression =
      ConstantExpression::FromValue(Value(referenced_data_file.type));
    data_file.children.push_back(referenced_data_file);
  }

  // content_offset - optional
  if (iceberg_version >= 3) {
    MultiFileColumnDefinition content_offset("content_offset",
                                             LogicalType::BIGINT);
    content_offset.identifier = Value::INTEGER(CONTENT_OFFSET);
    content_offset.default_expression =
      ConstantExpression::FromValue(Value(content_offset.type));
    data_file.children.push_back(content_offset);
  }

  // content_size_in_bytes - optional
  if (iceberg_version >= 3) {
    MultiFileColumnDefinition content_size_in_bytes("content_size_in_bytes",
                                                    LogicalType::BIGINT);
    content_size_in_bytes.identifier = Value::INTEGER(CONTENT_SIZE_IN_BYTES);
    content_size_in_bytes.default_expression =
      ConstantExpression::FromValue(Value(content_size_in_bytes.type));
    data_file.children.push_back(content_size_in_bytes);
  }

  schema.push_back(data_file);
  return schema;
}

}  // namespace manifest_file

bool IcebergAvroMultiFileReader::Bind(MultiFileOptions& options,
                                      MultiFileList& files,
                                      std::vector<LogicalType>& return_types,
                                      std::vector<Identifier>& names,
                                      MultiFileReaderBindData& bind_data) {
  auto& iceberg_avro_list = dynamic_cast<IcebergAvroMultiFileList&>(files);

  // Determine if we're reading manifest-list or manifest based on context
  auto& scan_info = *iceberg_avro_list.info;
  auto& type = scan_info.type;
  auto& metadata = scan_info.metadata;
  auto& snapshot = *scan_info.snapshot_info.snapshot;

  // Build the expected schema with field IDs
  std::vector<MultiFileColumnDefinition> schema;
  if (type == AvroScanInfoType::MANIFEST_LIST) {
    schema = manifest_list::BuildManifestListSchema(metadata);
  } else {
    auto& manifest_file_scan = downCast<IcebergManifestFileScanInfo>(scan_info);
    auto& partition_field_id_to_type =
      manifest_file_scan.partition_field_id_to_type;
    schema = manifest_file::BuildManifestSchema(snapshot, metadata,
                                                partition_field_id_to_type);
  }

  // Populate return_types and names from schema
  irs::containers::ReserveMore(names, schema.size());
  irs::containers::ReserveMore(return_types, schema.size());
  for (auto& col : schema) {
    return_types.push_back(col.type);
    names.push_back(Identifier(col.name));
  }

  // Set the schema in bind_data - framework will use this for mapping
  bind_data.schema = std::move(schema);
  bind_data.mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
  return true;
}

// Recursively walk a BoundCastInfo and replace TryVectorNullCast ->
// ReinterpretCast wherever the source and target types share the same physical
// representation.  This handles the case where Spark writes DAY-transform
// partition values as an avro 'date' logical type (int32) rather than a plain
// int32. DuckDB-Avro returns DATE, while DuckDB-Iceberg expects INTEGER for a
// day transform, both are PhysicalType::INT32 so a bitwise reinterpret is
// always correct. This is only executed for Avro Manifests, and does not happen
// in any other reads
static void FixSamePhysicalTypeCasts(BoundCastInfo& cast_info,
                                     const LogicalType& source_type,
                                     const LogicalType& target_type) {
  if (cast_info.IsNullCast() &&
      source_type.InternalType() == target_type.InternalType()) {
    cast_info.SetFunction(DefaultCasts::ReinterpretCast);
    return;
  }
  auto cast_data = cast_info.GetCastData();
  if (!cast_data) {
    return;
  }
  if (source_type.id() != LogicalTypeId::STRUCT ||
      target_type.id() != LogicalTypeId::STRUCT) {
    return;
  }
  auto& struct_data = downCast<StructBoundCastData>(*cast_data);
  auto& src_children = StructType::GetChildTypes(source_type);
  auto& tgt_children = StructType::GetChildTypes(target_type);
  for (idx_t i = 0; i < struct_data.child_cast_info.size(); i++) {
    auto src_idx = struct_data.source_indexes[i];
    auto tgt_idx = struct_data.target_indexes[i];
    if (src_idx >= src_children.size() || tgt_idx >= tgt_children.size()) {
      continue;
    }
    FixSamePhysicalTypeCasts(struct_data.child_cast_info[i],
                             src_children[src_idx].second,
                             tgt_children[tgt_idx].second);
  }
}

static void FixSamePhysicalTypeCastsInExpr(Expression& expr) {
  auto expression_type = expr.GetExpressionType();
  if (expression_type == ExpressionType::OPERATOR_CAST) {
    auto& cast_expr = downCast<BoundFunctionExpression>(expr);
    FixSamePhysicalTypeCasts(
      BoundCastExpression::GetBoundCastMutable(cast_expr),
      BoundCastExpression::SourceType(cast_expr), cast_expr.GetReturnType());
  } else if (expression_type == ExpressionType::BOUND_FUNCTION) {
    for (auto& child :
         downCast<BoundFunctionExpression>(expr).GetChildrenMutable()) {
      if (child) {
        FixSamePhysicalTypeCastsInExpr(*child);
      }
    }
  }
}

ReaderInitializeType IcebergAvroMultiFileReader::InitializeReader(
  MultiFileReaderData& reader_data, const MultiFileBindData& bind_data,
  const std::vector<MultiFileColumnDefinition>& global_columns,
  const std::vector<ColumnIndex>& global_column_ids,
  optional_ptr<TableFilterSet> table_filters, ClientContext& context,
  MultiFileGlobalState& gstate) {
  auto result = MultiFileReader::InitializeReader(
    reader_data, bind_data, global_columns, global_column_ids, table_filters,
    context, gstate);
  bool has_day_transform = false;
  auto get_function_info = function_info.get();
  if (get_function_info) {
    auto& avro_scan_info = downCast<IcebergAvroScanInfo>(*get_function_info);
    if (avro_scan_info.type == AvroScanInfoType::MANIFEST_FILE) {
      auto& manifest_scan_info =
        downCast<IcebergManifestFileScanInfo>(avro_scan_info);
      auto file_idx = manifest_scan_info.GetManifestIndex(
        reader_data.reader->file_list_idx.GetIndex());
      absl::MutexLock manifest_guard(
        manifest_scan_info.GetManifestLock(file_idx));
      auto& manifest_list_entry = manifest_scan_info.manifest_files[file_idx];
      if (!manifest_list_entry.manifest_metadata) {
        auto manifest_path = manifest_list_entry.file.manifest_path.empty()
                               ? reader_data.reader->GetFileName()
                               : manifest_list_entry.file.manifest_path;
        manifest_list_entry.manifest_metadata.emplace(ParseManifestMetadata(
          reader_data.reader->GetMetadata(), manifest_path));
      }
    }
    for (auto& partition_spec : avro_scan_info.metadata.partition_specs) {
      for (auto& spec_field : partition_spec.second.fields) {
        if (absl::EqualsIgnoreCase(spec_field.transform.RawType(), "day")) {
          has_day_transform = true;
          break;
        }
      }
      if (has_day_transform) {
        break;
      }
    }
  }

  if (has_day_transform || !get_function_info) {
    for (auto& expr : reader_data.expressions) {
      if (expr) {
        FixSamePhysicalTypeCastsInExpr(*expr);
      }
    }
  }
  return result;
}

void IcebergAvroMultiFileReader::FinalizeChunk(
  ClientContext& context, const MultiFileBindData& bind_data,
  BaseFileReader& reader, const MultiFileReaderData& reader_data,
  DataChunk& input_chunk, DataChunk& output_chunk, ExpressionExecutor& executor,
  optional_ptr<MultiFileReaderGlobalState> global_state_p) {
  // Base class finalization first
  MultiFileReader::FinalizeChunk(context, bind_data, reader, reader_data,
                                 input_chunk, output_chunk, executor,
                                 global_state_p);

  auto scan_info = downCast<IcebergAvroScanInfo>(function_info);
  auto& metadata = scan_info->metadata;
  switch (scan_info->type) {
    case AvroScanInfoType::MANIFEST_FILE: {
      auto& manifest_scan_info =
        downCast<IcebergManifestFileScanInfo>(*scan_info);
      auto manifest_file_idx =
        manifest_scan_info.GetManifestIndex(reader.file_list_idx.GetIndex());
      auto& manifest_file =
        manifest_scan_info.manifest_files[manifest_file_idx];

      //! InitializeReader publishes this immutable value under the per-manifest
      //! lock before this reader can produce chunks.
      D_ASSERT(manifest_file.manifest_metadata);
      auto& manifest_metadata = *manifest_file.manifest_metadata;
      auto spec_id = manifest_metadata.partition_spec_id;
      auto partition_spec_p = metadata.FindPartitionSpecById(spec_id);
      if (!partition_spec_p) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(
            "Manifest file '", manifest_file.file.manifest_path,
            "' key-value metadata references partition-spec-id: ", spec_id,
            ", but no spec with that ID exists in the metadata"));
      }
      auto& partition_spec = *partition_spec_p;

      IcebergManifestReaderInput input(manifest_metadata, partition_spec,
                                       metadata.iceberg_version);

      std::vector<IcebergManifestEntry> decoded_entries;
      manifest_file::ManifestReader::ReadChunk(
        output_chunk, manifest_scan_info.partition_field_id_to_type, input,
        decoded_entries);

      absl::MutexLock manifest_guard(
        manifest_scan_info.GetManifestLock(manifest_file_idx));
      auto& manifest_entries = manifest_file.GetOrCreateManifestEntries();
      idx_t start_index = manifest_entries.size();
      if (manifest_scan_info.read_state) {
        //! Streaming consumers retain references into this vector after
        //! publication. LoadManifestList reserves the exact manifest-list file
        //! count before it enables this path, so exceeding the reserved
        //! capacity means the advertised count was wrong; appending would
        //! invalidate those references.
        if (decoded_entries.size() >
            manifest_entries.capacity() - manifest_entries.size()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("Manifest '", manifest_file.file.manifest_path,
                    "' contains more entries than its manifest-list counts"));
        }
      }
      irs::containers::ReserveMore(manifest_entries, decoded_entries.size());
      for (auto& entry : decoded_entries) {
        manifest_entries.push_back(std::move(entry));
      }
      if (manifest_scan_info.read_state) {
        auto& read_state = *manifest_scan_info.read_state;
        read_state.PushBatch(ManifestReadBatch(manifest_file_idx, start_index,
                                               manifest_entries.size(),
                                               manifest_entries.data()));
      }
      break;
    }
    case AvroScanInfoType::MANIFEST_LIST: {
      auto& manifest_scan_info =
        downCast<IcebergManifestListScanInfo>(*scan_info);
      manifest_list::ManifestListReader::ReadChunk(
        output_chunk, metadata.iceberg_version, manifest_scan_info.result);
      break;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("AvroScanInfoType not implemented"));
  }
  return;
}

std::shared_ptr<MultiFileList> IcebergAvroMultiFileReader::CreateFileList(
  ClientContext& context, const std::vector<std::string>& paths,
  const FileGlobInput& glob_input) {
  auto scan_info = downCast<IcebergAvroScanInfo>(function_info);
  std::vector<OpenFileInfo> open_files;

  if (scan_info->type == AvroScanInfoType::MANIFEST_LIST) {
    D_ASSERT(paths.size() == 1);
    open_files.emplace_back(paths[0]);
    auto& file_info = open_files.back();
    file_info.extended_info = std::make_unique<ExtendedOpenFileInfo>();
    file_info.extended_info->options["validate_external_file_cache"] =
      Value::BOOLEAN(false);
    file_info.extended_info->options["force_full_download"] =
      Value::BOOLEAN(true);
    file_info.extended_info->etag = std::string();
    file_info.extended_info->last_modified = timestamp_t(0);
  } else {
    auto& manifest_files_scan =
      downCast<IcebergManifestFileScanInfo>(*scan_info);
    auto& manifest_files = manifest_files_scan.manifest_files;
    auto& options = manifest_files_scan.options;
    auto& iceberg_path = manifest_files_scan.iceberg_path;
    irs::containers::ReserveMore(open_files,
                                 manifest_files_scan.manifest_indexes.size());
    for (auto manifest_idx : manifest_files_scan.manifest_indexes) {
      auto& manifest = manifest_files[manifest_idx];
      auto full_path =
        options.allow_moved_paths
          ? IcebergUtils::GetFullPath(iceberg_path,
                                      manifest_files_scan.metadata.location,
                                      manifest.file.manifest_path)
          : manifest.file.manifest_path;
      open_files.emplace_back(full_path);
      auto& file_info = open_files.back();
      file_info.extended_info = std::make_unique<ExtendedOpenFileInfo>();
      file_info.extended_info->options["validate_external_file_cache"] =
        Value::BOOLEAN(false);
      file_info.extended_info->options["force_full_download"] =
        Value::BOOLEAN(true);
      if (manifest.file.manifest_length > 0) {
        file_info.extended_info->file_size =
          NumericCast<idx_t>(manifest.file.manifest_length);
      }
      file_info.extended_info->etag = std::string();
      file_info.extended_info->last_modified = timestamp_t(0);
      file_info.extended_info->options["partition_spec_id"] =
        Value::INTEGER(manifest.file.partition_spec_id);
      if (!manifest.file.sequence_number) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("manifest_file.sequence_number is not set"));
      }
      file_info.extended_info->options["sequence_number"] =
        Value::BIGINT(*manifest.file.sequence_number);
      file_info.extended_info->options["manifest_file_path"] =
        Value(manifest.file.manifest_path);
    }
  }

  auto res = std::make_unique<IcebergAvroMultiFileList>(scan_info,
                                                        std::move(open_files));
  return std::move(res);
}

}  // namespace duckdb
