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

#include "server/remote/iceberg/metadata/table_metadata.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/metadata/snapshot.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/rest/list.hpp"
#include "server/remote/iceberg/utils.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

optional_ptr<const IcebergColumnDefinition>
IcebergTableMetadataSchemas::FindColumnByFieldId(int32_t field_id) const {
  for (auto& schema_entry : schemas) {
    auto& schema = *schema_entry.second;
    auto column = schema.TryGetColumnByFieldId(field_id);
    if (column) {
      return column;
    }
  }
  return nullptr;
}

const IcebergTableSchema& IcebergTableMetadataSchemas::GetSchemaFromId(
  int32_t schema_id) const {
  auto it = schemas.find(schema_id);
  if (it == schemas.end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Schema id ", schema_id, " not found in Iceberg metadata"));
  }
  return *it->second;
}

void IcebergTableMetadataSchemas::ForEachSchema(
  const std::function<void(const IcebergTableSchema&)>& callback) const {
  for (auto& entry : schemas) {
    callback(*entry.second);
  }
}

bool IcebergTableMetadataSchemas::IsEmpty() const { return schemas.empty(); }

//! ----------- Select Snapshot -----------

optional_ptr<const IcebergSnapshot>
IcebergTableMetadata::FindSnapshotByIdInternal(int64_t target_id) const {
  auto it = snapshots.find(target_id);
  if (it == snapshots.end()) {
    return nullptr;
  }
  return it->second;
}

optional_ptr<const IcebergSnapshot>
IcebergTableMetadata::GetSnapshotByTimestampMS(timestamp_ms_t timestamp) const {
  // Per Iceberg spec, point-in-time resolution should use snapshot-log (the
  // history of refs.main). Searching the global snapshots map would incorrectly
  // pick side-branch tips - see duckdb-iceberg#969.
  //
  // All comparisons below are in raw epoch-millis: snapshot_log stores ms, and
  // we convert the incoming lookup timestamp to ms once here.
  if (!snapshot_log.empty()) {
    // snapshot_log is sorted ascending by timestamp_ms; walk newest-first and
    // return the first entry whose snapshot still exists in the snapshots map
    // (spec allows expired snapshots to leave dangling log entries).
    for (auto it = snapshot_log.rbegin(); it != snapshot_log.rend(); ++it) {
      if (it->second <= timestamp) {
        if (auto snap = FindSnapshotByIdInternal(it->first)) {
          return snap;
        }
      }
    }
    return nullptr;
  }

  // scan all snapshots for the largest timestamp_ms <= target.
  optional_ptr<const IcebergSnapshot> max_snapshot = nullptr;
  for (auto& it : snapshots) {
    auto& snapshot = it.second;
    const bool can_be_seen_by_transaction = snapshot.timestamp_ms <= timestamp;
    if (!can_be_seen_by_transaction) {
      continue;
    }
    if (!max_snapshot || snapshot.timestamp_ms >= max_snapshot->timestamp_ms) {
      max_snapshot = snapshot;
    }
  }
  return max_snapshot;
}

const IcebergTableSchema& IcebergTableMetadata::GetSchemaFromId(
  int32_t schema_id) const {
  return schemas.GetSchemaFromId(schema_id);
}

optional_ptr<const IcebergPartitionSpec>
IcebergTableMetadata::FindPartitionSpecById(int32_t spec_id) const {
  auto it = partition_specs.find(spec_id);
  if (it == partition_specs.end()) {
    return nullptr;
  }
  return it->second;
}

optional_ptr<const IcebergSortOrder> IcebergTableMetadata::FindSortOrderById(
  int32_t sort_id) const {
  auto it = sort_specs.find(sort_id);
  if (it == sort_specs.end()) {
    return nullptr;
  }
  return it->second;
}

const irs::containers::FlatHashMap<int32_t, IcebergSortOrder>&
IcebergTableMetadata::GetSortOrderSpecs() const {
  return sort_specs;
}

const irs::containers::FlatHashMap<int32_t, IcebergPartitionSpec>&
IcebergTableMetadata::GetPartitionSpecs() const {
  return partition_specs;
}

optional_ptr<const IcebergSnapshot> IcebergTableMetadata::GetLatestSnapshot()
  const {
  if (!current_snapshot_id) {
    return nullptr;
  }
  return GetSnapshotById(*current_snapshot_id);
}

const IcebergTableSchema& IcebergTableMetadata::GetLatestSchema() const {
  return GetSchemaFromId(current_schema_id);
}

bool IcebergTableMetadata::HasPartitionSpec() const {
  auto spec = GetLatestPartitionSpec();
  return !spec.fields.empty();
}

const IcebergPartitionSpec& IcebergTableMetadata::GetLatestPartitionSpec()
  const {
  auto res = FindPartitionSpecById(default_spec_id);
  if (!res) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Partition spec id ", default_spec_id,
                            " not found in Iceberg metadata"));
  }
  return *res;
}

bool IcebergTableMetadata::HasSortOrder() const {
  return default_sort_order_id.IsValid();
}

const IcebergSortOrder& IcebergTableMetadata::GetLatestSortOrder() const {
  D_ASSERT(HasSortOrder());
  auto sort_order_id = default_sort_order_id.GetIndex();
  auto res = FindSortOrderById(sort_order_id);
  if (!res) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Sort order id ", sort_order_id,
                            " not found in Iceberg metadata"));
  }
  return *res;
}

optional_ptr<const IcebergSnapshot> IcebergTableMetadata::GetSnapshotById(
  int64_t snapshot_id) const {
  auto snapshot = FindSnapshotByIdInternal(snapshot_id);
  if (!snapshot) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Could not find snapshot with id ", snapshot_id));
  }
  return snapshot;
}

IcebergSnapshotScanInfo IcebergTableMetadata::GetSnapshot(
  const IcebergSnapshotLookup& lookup) const {
  IcebergSnapshotScanInfo snapshot_info;
  snapshot_info.schema_id = GetCurrentSchemaId();
  switch (lookup.GetSource()) {
    case SnapshotSource::LATEST:
      snapshot_info.snapshot = GetLatestSnapshot();
      return snapshot_info;
    case SnapshotSource::FROM_ID:
      snapshot_info.snapshot = GetSnapshotById(lookup.GetSnapshotId());
      break;
    case SnapshotSource::FROM_TIMESTAMP:
      snapshot_info.snapshot =
        GetSnapshotByTimestampMS(lookup.GetSnapshotTimestamp());
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("SnapshotSource type not implemented"));
  }
  if (snapshot_info.snapshot) {
    snapshot_info.schema_id =
      snapshot_info.snapshot->schema_id.value_or(snapshot_info.schema_id);
  }
  return snapshot_info;
}

//! ----------- Find Metadata -----------

static std::string MetadataFileName(std::string_view format,
                                    std::string_view version,
                                    std::string_view compression_suffix) {
  const auto parsed = absl::ParsedFormat<'s', 's'>::NewAllowIgnored(format);
  if (!parsed) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Invalid 'version_name_format' '", format,
                            "': the version and the compression suffix are "
                            "each a '%s' in it"));
  }
  return absl::StrFormat(*parsed, version, compression_suffix);
}

// Function to generate a metadata file url from version and format string
// default format is "v%s%s.metadata.json" -> v00###-xxxxxxxxx-.gz.metadata.json
static std::string GenerateMetaDataUrl(FileSystem& fs,
                                       const std::string& meta_path,
                                       std::string& table_version,
                                       const IcebergOptions& options) {
  // TODO: Need to URL Encode table_version
  std::string compression_suffix = "";
  std::string url;
  if (options.metadata_compression_codec == "gzip") {
    compression_suffix = ".gz";
  }
  std::vector<std::string_view> version_name_formats;
  if (!options.version_name_format.empty()) {
    version_name_formats =
      absl::StrSplit(absl::StripSuffix(options.version_name_format, ","), ',');
  }
  std::vector<std::string> tried_paths;
  irs::pg::SqlErrorData refused;
  for (const auto try_format : version_name_formats) {
    url = fs.JoinPath(meta_path, MetadataFileName(try_format, table_version,
                                                  compression_suffix));
    tried_paths.push_back(url);
    irs::pg::SqlErrorData error;
    switch (fs.TryFileExists(url, nullptr, &error)) {
      case FileExistence::EXISTS:
        return url;
      case FileExistence::MISSING:
        break;
      case FileExistence::FORBIDDEN:
        if (!refused.errcode) {
          refused = std::move(error);
        }
        break;
      default:
        irs::ThrowSqlError(std::move(error));
    }
  }

  auto error =
    absl::StrCat("Iceberg metadata file not found for table version '",
                 table_version, "' using '", options.metadata_compression_codec,
                 "' compression and format(s): '", options.version_name_format,
                 "', tried paths:\n", absl::StrJoin(tried_paths, "\n"));
  if (refused.errcode) {
    refused.errmsg.insert(0, absl::StrCat(error, "\n"));
    irs::ThrowSqlError(std::move(refused));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG(error));
}

std::string IcebergTableMetadata::GetTableVersionFromHint(
  const std::string& meta_path, FileSystem& fs,
  std::string version_file = DEFAULT_VERSION_HINT_FILE) {
  return IcebergUtils::FileToString(fs.JoinPath(meta_path, version_file), fs);
}

std::string IcebergTableMetadata::GuessTableVersion(
  const std::string& meta_path, FileSystem& fs, const IcebergOptions& options) {
  std::string selected_metadata;
  std::string version_pattern =
    "*";  // TODO: Different "table_version" strings could customize this
  std::string compression_suffix = "";

  auto& metadata_compression_codec = options.metadata_compression_codec;
  auto& version_format = options.version_name_format;

  if (metadata_compression_codec == "gzip") {
    compression_suffix = ".gz";
  }

  std::vector<std::string_view> version_formats;
  if (!version_format.empty()) {
    version_formats =
      absl::StrSplit(absl::StripSuffix(version_format, ","), ',');
  }
  for (const auto try_format : version_formats) {
    auto glob_pattern =
      MetadataFileName(try_format, version_pattern, compression_suffix);

    auto found_versions = fs.Glob(fs.JoinPath(meta_path, glob_pattern));
    if (found_versions.size() > 0) {
      selected_metadata =
        PickTableVersion(found_versions, version_pattern, glob_pattern);
      if (!selected_metadata.empty()) {  // Found one
        return selected_metadata;
      }
    }
  }

  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Could not guess Iceberg table version using '",
            metadata_compression_codec, "' compression and format(s): '",
            version_format, "'"));
}

std::string IcebergTableMetadata::PickTableVersion(
  std::span<OpenFileInfo> found_metadata, std::string& version_pattern,
  std::string& glob) {
  // TODO: Different "table_version" strings could customize this
  // For now: just sort the versions and take the largest
  if (!found_metadata.empty()) {
    absl::c_sort(found_metadata,
                 [](const OpenFileInfo& a, const OpenFileInfo& b) {
                   return a.path < b.path;
                 });
    return found_metadata.back().path;
  } else {
    return {};
  }
}

std::string IcebergTableMetadata::GetMetaDataPath(
  ClientContext& context, const std::string& path, FileSystem& fs,
  const IcebergOptions& options) {
  std::string version_hint;
  std::string meta_path = fs.JoinPath(path, "metadata");

  auto& table_version = options.table_version;

  if (absl::EndsWith(path, ".json")) {
    // We've been given a real metadata path. Nothing else to do.
    return path;
  }
  if (absl::EndsWith(table_version, ".text") ||
      absl::EndsWith(table_version, ".txt")) {
    // We were given a hint filename
    version_hint = GetTableVersionFromHint(meta_path, fs, table_version);
    return GenerateMetaDataUrl(fs, meta_path, version_hint, options);
  }
  if (table_version != UNKNOWN_TABLE_VERSION) {
    // We were given an explicit version number
    version_hint = table_version;
    return GenerateMetaDataUrl(fs, meta_path, version_hint, options);
  }
  if (fs.FileExists(fs.JoinPath(meta_path, DEFAULT_VERSION_HINT_FILE))) {
    // We're guessing, but a version-hint.text exists so we'll use that
    version_hint =
      GetTableVersionFromHint(meta_path, fs, DEFAULT_VERSION_HINT_FILE);
    return GenerateMetaDataUrl(fs, meta_path, version_hint, options);
  }
  if (!options.version_explicitly_set &&
      !Settings::Get<UnsafeEnableVersionGuessingSetting>(context)) {
    // Make sure we're allowed to guess versions
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Failed to read iceberg table. No version was provided and no "
              "version-hint could be found, globbing the filesystem to locate "
              "the latest version is disabled by default as this is considered "
              "unsafe and could result in reading uncommitted data. To enable "
              "this use 'SET ",
              UnsafeEnableVersionGuessingSetting::Name, " = true;'"));
  }

  // We are allowed to guess to guess from file paths
  return GuessTableVersion(meta_path, fs, options);
}

void IcebergTableMetadata::SetCurrentSchemaId(int32_t value) {
  current_schema_id = value;
}

int32_t IcebergTableMetadata::GetCurrentSchemaId() const {
  return current_schema_id;
}

IcebergTableSchema& IcebergTableMetadataSchemas::AddSchemaOrGetExisting(
  std::shared_ptr<IcebergTableSchema> schema) {
  if (!schema) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Can't add NULL schema"));
  }
  for (auto& it : schemas) {
    auto& item = *it.second;
    if (schema->Equals(item)) {
      return item;
    }
  }
  auto new_schema_id = schema->schema_id;
  auto res = schemas.emplace(new_schema_id, std::move(schema));
  if (!res.second) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Attempted to add schema with id ", new_schema_id,
                            ", but this already exists in the table!"));
  }
  return *res.first->second;
}

const IcebergTableMetadataSchemas& IcebergTableMetadata::GetSchemas() const {
  return schemas;
}

IcebergTableMetadataSchemas& IcebergTableMetadata::GetSchemasMutable() {
  return schemas;
}

optional_ptr<const IcebergColumnDefinition>
IcebergTableMetadata::FindColumnByFieldId(int32_t field_id) const {
  return schemas.FindColumnByFieldId(field_id);
}

bool IcebergTableMetadata::HasLastPartitionId() const {
  return last_partition_field_id.IsValid();
}

int32_t IcebergTableMetadata::GetLastPartitionFieldId() const {
  D_ASSERT(HasLastPartitionId());
  return static_cast<int32_t>(last_partition_field_id.GetIndex());
}

//! ----------- Parse the Metadata JSON -----------

rest_api_objects::TableMetadata IcebergTableMetadata::Parse(
  const std::string& path, FileSystem& fs,
  const std::string& metadata_compression_codec) {
  std::string json_content;
  if (metadata_compression_codec == "gzip" ||
      absl::EndsWith(path, "gz.metadata.json")) {
    json_content = IcebergUtils::GzFileToString(path, fs);
  } else {
    json_content = IcebergUtils::FileToString(path, fs);
  }
  auto doc = JSONDocument::Parse(json_content.c_str(), json_content.size());
  return rest_api_objects::TableMetadata::FromJSON(
    doc->GetRoot(), ERRCODE_BAD_COPY_FILE_FORMAT);
}

IcebergTableMetadata::IcebergTableMetadata(IcebergTableMetadataSchemas schemas)
  : schemas(std::move(schemas)) {}

IcebergTableMetadata IcebergTableMetadata::FromTableMetadata(
  const rest_api_objects::TableMetadata& table_metadata) {
  if (table_metadata.format_version < 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "'format-version' ", table_metadata.format_version,
        " in the metadata.json file is not a valid Iceberg format version"));
  }
  if (table_metadata.format_version > MAX_ICEBERG_FORMAT_VERSION) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Iceberg format-version ", table_metadata.format_version,
              " is not supported, the highest supported version is ",
              MAX_ICEBERG_FORMAT_VERSION));
  }
  irs::containers::FlatHashMap<int32_t, std::shared_ptr<IcebergTableSchema>>
    schemas;
  if (table_metadata.schemas) {
    for (auto& schema : *table_metadata.schemas) {
      if (!schema.object_1.schema_id) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("'schema-id' field is missing from a schema in "
                                "the metadata.json file"));
      }
      schemas.emplace(*schema.object_1.schema_id,
                      IcebergTableSchema::ParseSchema(schema));
    }
  } else if (table_metadata.format_version == 1 && table_metadata.schema) {
    auto schema = table_metadata.schema->Copy();
    if (!schema.object_1.schema_id) {
      schema.object_1.schema_id = 0;
    }
    schemas.emplace(*schema.object_1.schema_id,
                    IcebergTableSchema::ParseSchema(schema));
  }
  IcebergTableMetadata res(IcebergTableMetadataSchemas(std::move(schemas)));

  res.table_uuid = table_metadata.table_uuid;
  if (!table_metadata.location) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("'location' field is missing from the metadata.json file"));
  }
  res.location = *table_metadata.location;
  res.iceberg_version = table_metadata.format_version;
  if (!table_metadata.last_updated_ms) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "'last-updated-ms' field is missing from the metadata.json file"));
  }
  res.last_updated_ms = timestamp_ms_t(*table_metadata.last_updated_ms);

  if (table_metadata.snapshots) {
    for (auto& snapshot : *table_metadata.snapshots) {
      res.snapshots.emplace(snapshot.snapshot_id,
                            IcebergSnapshot::ParseSnapshot(snapshot));
    }
  }
  if (table_metadata.snapshot_log) {
    res.snapshot_log.reserve(table_metadata.snapshot_log->value.size());
    for (auto& entry : table_metadata.snapshot_log->value) {
      res.snapshot_log.emplace_back(entry.snapshot_id, entry.timestamp_ms);
    }
    absl::c_sort(res.snapshot_log,
                 [](const std::pair<int64_t, timestamp_ms_t>& a,
                    const std::pair<int64_t, timestamp_ms_t>& b) {
                   return a.second < b.second;
                 });
  }
  if (table_metadata.partition_specs) {
    for (auto& spec : *table_metadata.partition_specs) {
      if (!spec.spec_id) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("'spec-id' field is missing from a partition "
                                "spec in the metadata.json file"));
      }
      res.partition_specs.emplace(
        *spec.spec_id,
        IcebergPartitionSpec::ParseFromJson(spec, res.iceberg_version));
    }
  } else if (res.iceberg_version == 1 && table_metadata.partition_spec) {
    rest_api_objects::PartitionSpec spec;
    spec.spec_id = 0;
    irs::containers::ReserveMore(spec.fields,
                                 table_metadata.partition_spec->size());
    for (auto& field : *table_metadata.partition_spec) {
      spec.fields.emplace_back(field.Copy());
    }
    res.partition_specs.emplace(
      0, IcebergPartitionSpec::ParseFromJson(spec, res.iceberg_version));
  }
  if (table_metadata.sort_orders) {
    for (auto& sort_order : *table_metadata.sort_orders) {
      res.sort_specs.emplace(sort_order.order_id,
                             IcebergSortOrder::ParseFromJson(sort_order));
    }
  }
  if (!table_metadata.current_schema_id) {
    if (res.iceberg_version == 1 && table_metadata.schema) {
      res.current_schema_id =
        table_metadata.schema->object_1.schema_id.value_or(0);
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "'current_schema_id' field is missing from the metadata.json file"));
    }
  } else {
    res.current_schema_id = *table_metadata.current_schema_id;
  }
  if (table_metadata.next_row_id) {
    res.next_row_id = *table_metadata.next_row_id;
  }

  if (table_metadata.current_snapshot_id &&
      *table_metadata.current_snapshot_id != -1) {
    res.current_snapshot_id = *table_metadata.current_snapshot_id;
  }

  if (table_metadata.last_sequence_number) {
    res.last_sequence_number = *table_metadata.last_sequence_number;
  } else {
    //! SPEC: Table metadata field last-sequence-number must default to 0
    res.last_sequence_number = 0;
  }

  if (table_metadata.default_spec_id) {
    res.default_spec_id = *table_metadata.default_spec_id;
  } else if (res.iceberg_version == 1 && table_metadata.partition_spec) {
    res.default_spec_id = 0;
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "'default-spec-id' field is missing from the metadata.json file"));
  }
  if (table_metadata.default_sort_order_id) {
    res.default_sort_order_id = *table_metadata.default_sort_order_id;
  }

  if (table_metadata.properties) {
    auto& properties = *table_metadata.properties;
    auto name_mapping = properties.find("schema.name-mapping.default");
    if (name_mapping != properties.end()) {
      auto doc = JSONDocument::Parse(name_mapping->second.c_str(),
                                     name_mapping->second.size());
      auto root = doc->GetRoot();
      idx_t mapping_index = 0;
      res.mappings.emplace_back();
      mapping_index++;
      IcebergFieldMapping::ParseFieldMappings(root, res.mappings, mapping_index,
                                              0);
    }

    // parse all table properties
    for (auto& property : properties) {
      res.table_properties.emplace(property.first, property.second);
    }
  }

  if (table_metadata.last_column_id) {
    res.last_column_id = *table_metadata.last_column_id;
  }

  if (table_metadata.last_partition_id) {
    res.last_partition_field_id = *table_metadata.last_partition_id;
  }

  if (table_metadata.metadata_log) {
    irs::containers::ReserveMore(res.metadata_log,
                                 table_metadata.metadata_log->value.size());
    for (auto& item : table_metadata.metadata_log->value) {
      res.metadata_log.emplace_back(item.metadata_file,
                                    timestamp_ms_t(item.timestamp_ms));
    }
  }
  return res;
}

IcebergTableMetadata IcebergTableMetadata::Copy() const {
  IcebergTableMetadata res(schemas);
  res.table_uuid = table_uuid;
  res.location = location;
  res.iceberg_version = iceberg_version;
  res.default_spec_id = default_spec_id;
  res.next_row_id = next_row_id;
  res.default_sort_order_id = default_sort_order_id;
  res.current_snapshot_id = current_snapshot_id;
  res.last_sequence_number = last_sequence_number;
  res.last_updated_ms = last_updated_ms;
  res.last_column_id = last_column_id;
  res.last_partition_field_id = last_partition_field_id;
  res.partition_specs = partition_specs;
  res.sort_specs = sort_specs;
  res.snapshots = snapshots;
  res.snapshot_log = snapshot_log;
  res.mappings = mappings;
  res.table_properties = table_properties;
  res.metadata_log = metadata_log;
  res.current_schema_id = current_schema_id;
  return res;
}

const irs::containers::FlatHashMap<std::string, std::string>&
IcebergTableMetadata::GetTableProperties() const {
  return table_properties;
}

const std::string& IcebergTableMetadata::GetLocation() const {
  return location;
}

const std::string IcebergTableMetadata::GetDataPath(FileSystem& fs) const {
  auto write_path = table_properties.find("write.data.path");
  // If write.data.path property is set, use it; otherwise use default location
  // + "/data"
  if (write_path != table_properties.end()) {
    return write_path->second;
  }
  return fs.JoinPath(location, "data");
}

const std::string IcebergTableMetadata::GetMetadataPath(FileSystem& fs) const {
  // If write.metadata.path property is set, use it; otherwise use default
  // location + "/metadata"
  auto metadata_path = table_properties.find("write.metadata.path");
  // If write.data.path property is set, use it; otherwise use default location
  // + "/metadata"
  if (metadata_path != table_properties.end()) {
    return metadata_path->second;
  }
  return fs.JoinPath(location, "metadata");
}

std::string_view IcebergTableMetadata::GetTableProperty(
  std::string_view name) const {
  const auto it = table_properties.find(name);
  return it == table_properties.end() ? std::string_view{} : it->second;
}

bool IcebergTableMetadata::AllowsMergeOnRead(
  std::string_view write_mode_property) const {
  const auto mode = GetTableProperty(write_mode_property);
  // if unset or merge-on-read, it supports positional deletes
  return mode == "merge-on-read" || mode.empty();
}

JSONMutableValue IcebergTableMetadata::SchemasToJSON(JSONWriter& writer) const {
  auto schemas_array = writer.CreateArray();
  schemas.ForEachSchema([&](const IcebergTableSchema& schema) {
    schemas_array.Append(schema.ToRESTObject().ToJSON(writer));
  });
  return schemas_array;
}

JSONMutableValue IcebergTableMetadata::PartitionsToJSON(
  JSONWriter& writer) const {
  auto partitions_array = writer.CreateArray();
  for (auto& it : partition_specs) {
    auto& partition_spec = it.second;
    partitions_array.Append(partition_spec.ToRESTObject().ToJSON(writer));
  }
  return partitions_array;
}

JSONMutableValue IcebergTableMetadata::TablePropertiesToJSON(
  JSONWriter& writer) const {
  auto properties_obj = writer.CreateObject();
  for (auto& property : table_properties) {
    auto& key = property.first;
    auto& val = property.second;
    properties_obj.AddString(key, val);
  }
  return properties_obj;
}

JSONMutableValue IcebergTableMetadata::SnapshotsToJSON(
  JSONWriter& writer) const {
  auto snapshots_array = writer.CreateArray();
  for (auto& it : snapshots) {
    auto& snapshot = it.second;
    auto snapshot_rest_object = snapshot.ToRESTObject();
    snapshots_array.Append(snapshot_rest_object.ToJSON(writer));
  }
  return snapshots_array;
}

JSONMutableValue IcebergTableMetadata::SnapshotLogToJSON(
  JSONWriter& writer) const {
  auto log_array = writer.CreateArray();
  for (auto& it : snapshots) {
    auto& snapshot = it.second;
    auto log_item = writer.CreateObject();
    if (!snapshot.snapshot_id) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("snapshot.snapshot_id is not set"));
    }
    log_item.Add("snapshot-id",
                 writer.CreateSignedInteger(*snapshot.snapshot_id));
    log_item.Add("timestamp-ms",
                 writer.CreateSignedInteger(snapshot.timestamp_ms.value));
    log_array.Append(log_item);
  }
  return log_array;
}

JSONMutableValue IcebergTableMetadata::SortOrdersToJSON(
  JSONWriter& writer) const {
  auto sort_orders_array = writer.CreateArray();
  for (auto& it : sort_specs) {
    auto& sort_order = it.second;
    sort_orders_array.Append(sort_order.ToRESTObject().ToJSON(writer));
  }
  return sort_orders_array;
}

std::string IcebergTableMetadata::ToJSON() const {
  JSONWriter writer;
  auto root_obj = writer.CreateObject();
  writer.SetRoot(root_obj);

  root_obj.Add("format-version", writer.CreateSignedInteger(iceberg_version));
  root_obj.AddString("table-uuid", table_uuid);
  root_obj.AddString("location", location);
  if (iceberg_version >= 2) {
    // Required since v2; readers may reject v2+ metadata without it
    root_obj.Add("last-sequence-number",
                 writer.CreateSignedInteger(last_sequence_number));
  }
  root_obj.Add("last-updated-ms",
               writer.CreateSignedInteger(last_updated_ms.value));
  if (last_column_id.IsValid()) {
    root_obj.Add("last-column-id",
                 writer.CreateSignedInteger(last_column_id.GetIndex()));
  }
  root_obj.Add("schemas", SchemasToJSON(writer));
  root_obj.Add("current-schema-id",
               writer.CreateSignedInteger(current_schema_id));
  root_obj.Add("partition-specs", PartitionsToJSON(writer));
  root_obj.Add("default-spec-id", writer.CreateSignedInteger(default_spec_id));
  if (last_partition_field_id.IsValid()) {
    root_obj.Add("last-partition-id", writer.CreateSignedInteger(
                                        last_partition_field_id.GetIndex()));
  }
  root_obj.Add("properties", TablePropertiesToJSON(writer));
  if (current_snapshot_id) {
    root_obj.Add("current-snapshot-id",
                 writer.CreateSignedInteger(*current_snapshot_id));
  }
  root_obj.Add("snapshots", SnapshotsToJSON(writer));
  root_obj.Add("snapshot-log", SnapshotLogToJSON(writer));
  root_obj.Add("sort-orders", SortOrdersToJSON(writer));
  if (default_sort_order_id.IsValid()) {
    root_obj.Add("default-sort-order-id",
                 writer.CreateSignedInteger(default_sort_order_id.GetIndex()));
  }
  if (iceberg_version >= 3) {
    // Required since v3 (row lineage)
    root_obj.Add("next-row-id",
                 writer.CreateSignedInteger(next_row_id ? *next_row_id : 0));
  }
  return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

void IcebergTableMetadata::WriteMetadata(ClientContext& context,
                                         const std::string& path) const {
  auto& fs = FileSystem::GetFileSystem(context);

  // Generate JSON using ToJSON()
  auto json_content = ToJSON();

  // Write to file
  auto file = fs.OpenFile(
    path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
  file->Write((void*)json_content.c_str(), json_content.size());
  file->Close();
}

bool IcebergTableMetadata::WriteVersionHint(
  ClientContext& context, const std::string& path,
  const std::string& version_hint) const {
  auto& fs = FileSystem::GetFileSystem(context);

  // The hint is the commit point of a new table. Local file systems create it
  // atomically (O_EXCL), so of two writers creating the same table only one
  // succeeds; on others this is a check right before the write.
  if (fs.FileExists(path)) {
    return false;
  }
  auto flags = FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE |
               FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE |
               FileFlags::FILE_FLAGS_NULL_IF_EXISTS;
  std::unique_ptr<FileHandle> file;
  try {
    file = fs.OpenFile(path, flags);
  } catch (const irs::SqlError&) {
    // Not every file system returns NULL for an existing file
    if (fs.FileExists(path)) {
      return false;
    }
    throw;
  }
  if (!file) {
    return false;
  }
  file->Write((void*)version_hint.c_str(), version_hint.size());
  file->Close();
  return true;
}

}  // namespace duckdb
