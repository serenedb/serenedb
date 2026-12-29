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

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/partition_spec.hpp"
#include "server/remote/iceberg/metadata/table_schema.hpp"
#include "server/remote/iceberg/planning/metadata_io/avro_multi_file_list.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_list_reader.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_reader.hpp"
#include "server/remote/iceberg/rest/partition_spec.hpp"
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
    throw InvalidConfigurationException(
      "%s is missing required Avro key-value metadata field '%s'",
      ManifestMetadataErrorPrefix(path), key);
  }
  return *value;
}

static std::string GetRequiredMetadataString(
  const InsertionOrderPreservingMap<Value>& metadata, const std::string& key,
  const std::string& path) {
  auto value = TryGetMetadataString(metadata, key);
  if (!value) {
    throw InvalidConfigurationException(
      "%s is missing required Avro key-value metadata field '%s'",
      ManifestMetadataErrorPrefix(path), key);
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

static std::optional<int32_t> FindSchemaId(const std::string& schema_json,
                                           const std::string& path,
                                           int32_t format_version,
                                           const IcebergTableMetadata& table) {
  if (const auto schema_id = TryParseSchemaIdFromSchemaJson(schema_json)) {
    return schema_id;
  }
  if (format_version > 1) {
    throw InvalidConfigurationException(
      "%s is missing required Avro key-value metadata field 'schema-id' and "
      "its 'schema' JSON does not "
      "contain one",
      ManifestMetadataErrorPrefix(path));
  }
  JSONParseError parse_error;
  const auto doc = JSONDocument::TryParse(schema_json.c_str(),
                                          schema_json.size(), parse_error);
  rest_api_objects::Schema schema;
  const auto error =
    doc ? schema.TryFromJSON(doc->GetRoot()) : std::string{"it is not JSON"};
  if (!error.empty()) {
    throw InvalidConfigurationException(
      "%s has an invalid 'schema' in its Avro key-value metadata: %s",
      ManifestMetadataErrorPrefix(path), error);
  }
  schema.object_1.schema_id = 0;
  const auto written = IcebergTableSchema::ParseSchema(schema);
  std::optional<int32_t> found;
  table.GetSchemas().ForEachSchema([&](const IcebergTableSchema& known) {
    if ((!found || known.schema_id < *found) && known.Equals(*written)) {
      found = known.schema_id;
    }
  });
  return found;
}

static IcebergPartitionSpec ParseManifestPartitionSpec(
  const std::string& spec_json, const std::string& path) {
  JSONParseError parse_error;
  const auto doc =
    JSONDocument::TryParse(spec_json.c_str(), spec_json.size(), parse_error);
  if (!doc || !doc->GetRoot().IsArray()) {
    throw InvalidConfigurationException(
      "%s has Avro key-value metadata field 'partition-spec' that is not a "
      "JSON array of partition fields",
      ManifestMetadataErrorPrefix(path));
  }
  rest_api_objects::PartitionSpec spec;
  spec.spec_id = 0;
  std::string error;
  doc->GetRoot().IterateArray([&](JSONValue value) {
    if (error.empty()) {
      error = spec.fields.emplace_back().TryFromJSON(value);
    }
  });
  if (!error.empty()) {
    throw InvalidConfigurationException(
      "%s has an invalid 'partition-spec' in its Avro key-value metadata: %s",
      ManifestMetadataErrorPrefix(path), error);
  }
  return IcebergPartitionSpec::ParseFromJson(spec, 1);
}

static int32_t FindPartitionSpecId(const std::string& spec_json,
                                   const std::string& path,
                                   int32_t listed_spec_id,
                                   const IcebergTableMetadata& table) {
  const auto written = ParseManifestPartitionSpec(spec_json, path);
  const auto is_written = [&](const IcebergPartitionSpec& spec) {
    return written.Equals(spec) &&
           absl::c_equal(written.fields, spec.fields,
                         [](const auto& left, const auto& right) {
                           return left.partition_field_id ==
                                  right.partition_field_id;
                         });
  };
  if (const auto listed = table.FindPartitionSpecById(listed_spec_id);
      listed && is_written(*listed)) {
    return listed_spec_id;
  }
  std::optional<int32_t> found;
  for (const auto& [spec_id, spec] : table.GetPartitionSpecs()) {
    if (!is_written(spec)) {
      continue;
    }
    if (found) {
      throw InvalidConfigurationException(
        "%s has no 'partition-spec-id', and its 'partition-spec' matches more "
        "than one partition spec of the table",
        ManifestMetadataErrorPrefix(path));
    }
    found = spec_id;
  }
  if (!found) {
    throw InvalidConfigurationException(
      "%s has no 'partition-spec-id', and its 'partition-spec' doesn't match "
      "any partition spec of the table",
      ManifestMetadataErrorPrefix(path));
  }
  return *found;
}

static IcebergManifestMetadata ParseManifestMetadata(
  const InsertionOrderPreservingMap<Value>& metadata, const std::string& path,
  const IcebergManifestFile& listed, const IcebergTableMetadata& table) {
  const auto has = [&](const std::string& key) {
    return metadata.find(key) != metadata.end();
  };
  const auto format_version =
    has("format-version")
      ? GetRequiredMetadataInt(metadata, "format-version", path)
      : 1;
  const auto schema_id =
    has("schema-id")
      ? GetRequiredMetadataInt(metadata, "schema-id", path)
      : FindSchemaId(GetRequiredMetadataString(metadata, "schema", path), path,
                     format_version, table);
  const auto partition_spec_id =
    format_version > 1 || has("partition-spec-id")
      ? GetRequiredMetadataInt(metadata, "partition-spec-id", path)
      : FindPartitionSpecId(
          GetRequiredMetadataString(metadata, "partition-spec", path), path,
          listed.partition_spec_id, table);

  auto content =
    format_version > 1 ? listed.content : IcebergManifestContentType::DATA;
  if (const auto written = TryGetMetadataString(metadata, "content")) {
    if (*written == "data") {
      content = IcebergManifestContentType::DATA;
    } else if (*written == "deletes") {
      content = IcebergManifestContentType::DELETE;
    } else {
      throw InvalidConfigurationException(
        "%s has invalid Avro key-value metadata content '%s'",
        ManifestMetadataErrorPrefix(path), *written);
    }
  }
  return IcebergManifestMetadata(schema_id, partition_spec_id, format_version,
                                 content);
}

namespace {

//! Map all the referenced partition spec ids to the partition fields that
//! *could* be referenced, any missing fields will be NULL
std::unique_ptr<IcebergColumnDefinition> ReadPartition(
  const std::map<idx_t, LogicalType>& partition_field_id_to_type) {
  auto partition = std::make_unique<IcebergColumnDefinition>();
  if (partition_field_id_to_type.empty()) {
    partition->type = LogicalType::SQLNULL;
    return partition;
  }
  std::vector<std::unique_ptr<IcebergColumnDefinition>> columns;
  columns.reserve(partition_field_id_to_type.size());
  for (const auto& [id, type] : partition_field_id_to_type) {
    auto& column = *columns.emplace_back(sdb::remote::NewColumn(
      absl::StrCat("r", id), static_cast<int32_t>(id), false));
    column.type = type;
  }
  sdb::remote::SetStruct(*partition, std::move(columns));
  return partition;
}

}  // namespace

bool IcebergAvroMultiFileReader::Bind(MultiFileOptions& options,
                                      MultiFileList& files,
                                      std::vector<LogicalType>& return_types,
                                      std::vector<Identifier>& names,
                                      MultiFileReaderBindData& bind_data) {
  auto& iceberg_avro_list = dynamic_cast<IcebergAvroMultiFileList&>(files);

  // Determine if we're reading manifest-list or manifest based on context
  auto& scan_info = *iceberg_avro_list.info;
  const auto version = scan_info.metadata.iceberg_version;
  const auto schema =
    scan_info.type == AvroScanInfoType::MANIFEST_LIST
      ? sdb::remote::SchemaOf<IcebergManifestFile>(version)
      : manifest_file::Schema(
          version,
          ReadPartition(downCast<IcebergManifestFileScanInfo>(scan_info)
                          .partition_field_id_to_type));

  irs::containers::ReserveMore(names, schema.size());
  irs::containers::ReserveMore(return_types, schema.size());
  irs::containers::ReserveMore(bind_data.schema, schema.size());
  for (const auto& column : schema) {
    return_types.push_back(column->type);
    names.emplace_back(column->name);
    bind_data.schema.push_back(column->GetMultiFileColumnDefinition());
  }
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
          reader_data.reader->GetMetadata(), manifest_path,
          manifest_list_entry.file, avro_scan_info.metadata));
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
        throw InvalidConfigurationException(
          "Manifest file '%s' key-value metadata references partition-spec-id: "
          "%d, but no spec with that ID exists in the metadata",
          manifest_file.file.manifest_path, spec_id);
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
          throw InvalidConfigurationException(
            "Manifest '%s' contains more entries than its manifest-list counts",
            manifest_file.file.manifest_path);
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
      throw InternalException("AvroScanInfoType not implemented");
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
        throw InvalidConfigurationException(
          "manifest_file.sequence_number is not set");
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
