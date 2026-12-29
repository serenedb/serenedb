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
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/remote/iceberg/metadata/avro_fields.hpp"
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

static IcebergManifestMetadata ParseManifestMetadata(
  const InsertionOrderPreservingMap<Value>& metadata, const std::string& path) {
  auto schema_id = TryGetMetadataInt(metadata, "schema-id");
  if (!schema_id) {
    auto schema_json = GetRequiredMetadataString(metadata, "schema", path);
    schema_id = TryParseSchemaIdFromSchemaJson(schema_json);
    if (!schema_id) {
      throw InvalidConfigurationException(
        "%s is missing required Avro key-value metadata field 'schema-id' and "
        "its 'schema' JSON does not "
        "contain one",
        ManifestMetadataErrorPrefix(path));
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
      throw InvalidConfigurationException(
        "%s has invalid Avro key-value metadata content '%s'",
        ManifestMetadataErrorPrefix(path), content);
    }
  } else if (format_version > 1) {
    throw InvalidConfigurationException(
      "%s has invalid Avro key-value metadata, content is missing",
      ManifestMetadataErrorPrefix(path));
  }
  return IcebergManifestMetadata(*schema_id, partition_spec_id, format_version,
                                 content);
}

static MultiFileColumnDefinition ColumnOf(const IcebergAvroField& field) {
  MultiFileColumnDefinition column(field.name, field.type);
  column.identifier = Value::INTEGER(field.id);
  switch (field.missing) {
    case IcebergMissingField::Fails:
      break;
    case IcebergMissingField::IsNull:
      column.default_expression =
        ConstantExpression::FromValue(Value(field.type));
      break;
    case IcebergMissingField::IsZero:
      column.default_expression =
        ConstantExpression::FromValue(Value::Numeric(field.type, int64_t{0}));
      break;
  }
  column.children.reserve(field.children.size());
  for (const auto& child : field.children) {
    column.children.push_back(ColumnOf(child));
  }
  return column;
}

bool IcebergAvroMultiFileReader::Bind(MultiFileOptions& options,
                                      MultiFileList& files,
                                      std::vector<LogicalType>& return_types,
                                      std::vector<Identifier>& names,
                                      MultiFileReaderBindData& bind_data) {
  auto& iceberg_avro_list = dynamic_cast<IcebergAvroMultiFileList&>(files);

  // Determine if we're reading manifest-list or manifest based on context
  auto& scan_info = *iceberg_avro_list.info;
  const auto version = scan_info.metadata.iceberg_version;
  const auto fields =
    scan_info.type == AvroScanInfoType::MANIFEST_LIST
      ? ManifestListFields(version)
      : ManifestFields(
          version,
          PartitionFieldToRead(downCast<IcebergManifestFileScanInfo>(scan_info)
                                 .partition_field_id_to_type));

  // Set the schema in bind_data - framework will use this for mapping
  irs::containers::ReserveMore(names, fields.size());
  irs::containers::ReserveMore(return_types, fields.size());
  bind_data.schema.reserve(fields.size());
  for (const auto& field : fields) {
    return_types.push_back(field.type);
    names.push_back(field.name);
    bind_data.schema.push_back(ColumnOf(field));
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
        throw InvalidConfigurationException(
          "Manifest file '%s' key-value metadata references partition-spec-id: "
          "%d, but no spec with that ID exists in the metadata",
          manifest_file.file.manifest_path, spec_id);
      }
      auto& partition_spec = *partition_spec_p;

      std::vector<IcebergManifestEntry> decoded_entries;
      ReadManifestChunk(output_chunk,
                        manifest_scan_info.partition_field_id_to_type,
                        manifest_metadata, partition_spec,
                        metadata.iceberg_version, decoded_entries);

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
      ReadManifestListChunk(output_chunk, metadata.iceberg_version,
                            manifest_scan_info.result);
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
  const auto add = [&](std::string path) -> ExtendedOpenFileInfo& {
    auto& file = open_files.emplace_back(std::move(path));
    file.extended_info = std::make_unique<ExtendedOpenFileInfo>();
    auto& info = *file.extended_info;
    info.options["validate_external_file_cache"] = Value::BOOLEAN(false);
    info.options["force_full_download"] = Value::BOOLEAN(true);
    info.etag = std::string();
    info.last_modified = timestamp_t(0);
    return info;
  };

  if (scan_info->type == AvroScanInfoType::MANIFEST_LIST) {
    D_ASSERT(paths.size() == 1);
    add(paths[0]);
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
      auto& info =
        add(options.allow_moved_paths
              ? IcebergUtils::GetFullPath(iceberg_path,
                                          manifest_files_scan.metadata.location,
                                          manifest.file.manifest_path)
              : manifest.file.manifest_path);
      if (manifest.file.manifest_length > 0) {
        info.file_size = NumericCast<idx_t>(manifest.file.manifest_length);
      }
      info.options["partition_spec_id"] =
        Value::INTEGER(manifest.file.partition_spec_id);
      if (!manifest.file.sequence_number) {
        throw InvalidConfigurationException(
          "manifest_file.sequence_number is not set");
      }
      info.options["sequence_number"] =
        Value::BIGINT(*manifest.file.sequence_number);
      info.options["manifest_file_path"] = Value(manifest.file.manifest_path);
    }
  }

  auto res = std::make_unique<IcebergAvroMultiFileList>(scan_info,
                                                        std::move(open_files));
  return std::move(res);
}

}  // namespace duckdb
