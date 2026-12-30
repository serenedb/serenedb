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

#include "server/remote/iceberg/metadata/manifest.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>

#include <functional>
#include <optional>
#include <span>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/remote/iceberg/metadata/avro_codec.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/partition_constants.hpp"

namespace duckdb {

std::string_view IcebergManifestEntryContentTypeToString(
  IcebergManifestEntryContentType type) {
  switch (type) {
    case IcebergManifestEntryContentType::DATA:
      return "DATA";
    case IcebergManifestEntryContentType::POSITION_DELETES:
      return "POSITION_DELETES";
    case IcebergManifestEntryContentType::EQUALITY_DELETES:
      return "EQUALITY_DELETES";
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Invalid Manifest Entry Content Type"));
  }
}

std::string_view IcebergManifestEntryStatusTypeToString(
  IcebergManifestEntryStatusType type) {
  switch (type) {
    case IcebergManifestEntryStatusType::EXISTING:
      return "EXISTING";
    case IcebergManifestEntryStatusType::ADDED:
      return "ADDED";
    case IcebergManifestEntryStatusType::DELETED:
      return "DELETED";
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Invalid matifest entry type"));
  }
}

std::map<idx_t, LogicalType> IcebergDataFile::GetFieldIdToTypeMapping(
  const IcebergSnapshotScanInfo& snapshot_info,
  const IcebergTableMetadata& metadata,
  const irs::containers::FlatHashSet<int32_t>& partition_spec_ids) {
  D_ASSERT(!partition_spec_ids.empty());
  auto& partition_specs = metadata.GetPartitionSpecs();
  auto& schema = metadata.GetSchemaFromId(snapshot_info.schema_id);

  std::map<idx_t, LogicalType> partition_field_id_to_type;
  for (auto& spec_id : partition_spec_ids) {
    auto& partition_spec = partition_specs.at(spec_id);
    auto& fields = partition_spec.GetFields();

    for (auto& field : fields) {
      auto type = IcebergPartitionConstants::GetType(field.source_id, schema,
                                                     metadata.GetSchemas());
      if (!type) {
        continue;
      }
      partition_field_id_to_type.emplace(
        field.partition_field_id, field.transform.GetSerializedType(*type));
    }
  }
  return partition_field_id_to_type;
}

const std::vector<IcebergExtendedPartitionInfo>
IcebergDataFile::GetExtendedPartitionInfo(
  const IcebergTableMetadata& metadata,
  const IcebergTableSchema& target_schema) const {
  if (partition_info.empty()) {
    return {};
  }

  // Build field_id -> (spec field, source_type) map from all partition specs.
  // Partition field ids are globally unique across all specs per the Iceberg
  // spec.
  struct PartitionFieldWithSourceType {
    const IcebergPartitionSpecField* field;
    const LogicalType* source_type;
  };

  irs::containers::FlatHashMap<uint64_t, PartitionFieldWithSourceType>
    field_id_to_partition_spec_and_source_type;
  for (auto& spec_pair : metadata.partition_specs) {
    for (auto& field : spec_pair.second.fields) {
      // Resolve promoted columns against the manifest schema; historical
      // schemas are only a fallback for source columns that have since been
      // dropped.
      auto source_type = IcebergPartitionConstants::GetType(
        field.source_id, target_schema, metadata.GetSchemas());
      if (!source_type) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("Partition ", field.GetPartitionSpecFieldName(),
                  " with field_id ", field.partition_field_id, " in data_file ",
                  file_path, " with source_id ", field.source_id,
                  " not found in any table schema"));
      }
      field_id_to_partition_spec_and_source_type.emplace(
        field.partition_field_id,
        PartitionFieldWithSourceType{&field, source_type.get()});
    }
  }

  std::vector<IcebergExtendedPartitionInfo> ret;
  ret.reserve(partition_info.size());
  for (auto& info : partition_info) {
    auto it = field_id_to_partition_spec_and_source_type.find(info.field_id);
    if (it == field_id_to_partition_spec_and_source_type.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Partition field_id ", info.field_id,
                              " not found in any partition spec"));
    }
    auto& resolved = it->second;
    IcebergExtendedPartitionInfo extended;
    extended.name = resolved.field->GetPartitionSpecFieldName();
    extended.field_id = info.field_id;
    extended.value = info.value;
    extended.source_id = resolved.field->source_id;
    extended.transform = resolved.field->transform;
    D_ASSERT(resolved.source_type);
    extended.source_type = *resolved.source_type;
    ret.push_back(std::move(extended));
  }
  return ret;
}

void IcebergDataFile::SetFirstRowId(std::optional<int64_t> value) {
  first_row_id = value;
}

bool IcebergDataFile::HasFirstRowId() const { return !!first_row_id; }

int64_t IcebergDataFile::GetFirstRowId() const {
  D_ASSERT(HasFirstRowId());
  return *first_row_id;
}

bool IcebergDataFile::IsDeletionVector() const {
  if (!referenced_data_file) {
    return false;
  }
  if (!content_offset) {
    return false;
  }
  if (!content_size_in_bytes) {
    return false;
  }
  return true;
}

int64_t IcebergDataFile::GetContentSizeInBytes() const {
  if (IsDeletionVector()) {
    return *content_size_in_bytes;
  }
  return file_size_in_bytes;
}

void IcebergManifestEntry::SetSequenceNumber(
  std::optional<sequence_number_t> value) {
  sequence_number = value;
}

void IcebergManifestEntry::SetFileSequenceNumber(
  std::optional<sequence_number_t> value) {
  file_sequence_number = value;
}

sequence_number_t IcebergManifestEntry::GetSequenceNumber(
  const IcebergManifestFile& manifest_file) const {
  if (!sequence_number) {
    if (status != IcebergManifestEntryStatusType::ADDED) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("'manifest_entry.sequence_number' is only "
                              "allowed to be NULL for ADDED entries"));
    }
    if (!manifest_file.sequence_number) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("'manifest_file.sequence_number' is not set"));
    }
    return *manifest_file.sequence_number;
  }
  return *sequence_number;
}

std::optional<sequence_number_t> IcebergManifestEntry::GetFileSequenceNumber(
  const IcebergManifestFile& manifest_file) const {
  if (!file_sequence_number &&
      status == IcebergManifestEntryStatusType::ADDED) {
    return manifest_file.sequence_number;
  }
  return file_sequence_number;
}

void IcebergManifestEntry::SetSnapshotId(std::optional<int64_t> value) {
  snapshot_id = value;
}

std::optional<int64_t> IcebergManifestEntry::GetSnapshotId(
  const IcebergManifestFile& manifest_file) const {
  if (snapshot_id) {
    return snapshot_id;
  }
  return manifest_file.added_snapshot_id;
}

namespace {

std::unique_ptr<IcebergColumnDefinition> WrittenPartition(
  std::span<const IcebergExtendedPartitionInfo> fields) {
  auto partition = std::make_unique<IcebergColumnDefinition>();
  if (fields.empty()) {
    partition->type = LogicalType::STRUCT(
      {{"__duckdb_empty_struct_marker", LogicalType::INTEGER}});
    return partition;
  }
  std::vector<std::unique_ptr<IcebergColumnDefinition>> columns;
  columns.reserve(fields.size());
  for (const auto& field : fields) {
    auto& column = *columns.emplace_back(sdb::remote::NewColumn(
      field.name, static_cast<int32_t>(field.field_id), false));
    column.type = field.transform.GetSerializedType(field.source_type);
  }
  sdb::remote::SetStruct(*partition, std::move(columns));
  return partition;
}

void WritePartitionValue(Vector& vector, idx_t row_idx, const Value& value) {
  if (value.IsNull()) {
    FlatVector::SetNull(vector, row_idx, true);
    return;
  }
  std::string error_message;
  auto cast_value =
    value.DefaultTryCastAs(vector.GetType(), &error_message, true);
  if (!cast_value) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("Could not cast partition value ", value.type().ToString(),
              " to ", vector.GetType().ToString()));
  }
  vector.SetValue(row_idx, *cast_value);
}

void WritePartitions(Vector& vector,
                     std::span<const IcebergManifestEntry> entries,
                     std::span<const IcebergExtendedPartitionInfo> fields) {
  auto& children = StructVector::GetEntries(vector);
  if (fields.empty()) {
    FlatVector::ValidityMutable(children[0]).SetAllInvalid(entries.size());
    return;
  }
  for (idx_t i = 0; i < fields.size(); ++i) {
    const auto field_id = fields[i].field_id;
    for (idx_t row = 0; row < entries.size(); ++row) {
      const auto& values = entries[row].data_file.partition_info;
      const auto found = absl::c_find_if(
        values, [&](const auto& value) { return value.field_id == field_id; });
      if (found == values.end()) {
        FlatVector::SetNull(children[i], row, true);
      } else {
        WritePartitionValue(children[i], row, found->value);
      }
    }
  }
}

}  // namespace
namespace manifest_file {

std::vector<std::unique_ptr<IcebergColumnDefinition>> Schema(
  int32_t version, std::unique_ptr<IcebergColumnDefinition> partition) {
  std::vector<std::unique_ptr<IcebergColumnDefinition>> file;
  sdb::remote::ForEachColumn<IcebergDataFile>(
    version,
    absl::Overload{
      [&](const IcebergDataFile::PartitionColumn& column, size_t) {
        partition->name = column.name;
        partition->id = column.id;
        partition->required = column.rules.required;
        file.push_back(std::move(partition));
      },
      [&](const auto& column, size_t) {
        file.push_back(sdb::remote::Describe<IcebergDataFile>(column, version));
      },
    });
  auto schema = sdb::remote::SchemaOf<IcebergManifestEntry>(version);
  auto& data_file = *schema.emplace_back(sdb::remote::NewColumn(
    "data_file", IcebergManifestEntry::kDataFileId, true));
  sdb::remote::SetStruct(data_file, std::move(file));
  return schema;
}

idx_t WriteToFile(const IcebergTableMetadata& table_metadata,
                  const IcebergManifestListEntry& manifest_entry,
                  ClientContext& context) {
  auto& manifest_file = manifest_entry.file;
  if (!manifest_entry.manifest_metadata) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Manifest entry for '", manifest_file.manifest_path,
                            "' is missing typed manifest metadata"));
  }
  const auto& metadata = *manifest_entry.manifest_metadata;
  const auto version = metadata.format_version;
  const std::span<const IcebergManifestEntry> entries{
    manifest_entry.GetManifestEntries()};
  D_ASSERT(!entries.empty());
  const auto partition_fields =
    entries.front().data_file.GetExtendedPartitionInfo(
      table_metadata, table_metadata.GetSchemaFromId(metadata.schema_id));

  return iceberg_avro_codec::WriteAvroFile(
    context, table_metadata, manifest_file.manifest_path, "manifest_entry",
    Schema(version, WrittenPartition(partition_fields)),
    GetManifestMetadata(table_metadata, metadata), entries.size(),
    [&](DataChunk& chunk, idx_t offset, idx_t count) {
      const auto rows = entries.subspan(offset, count);
      sdb::remote::ForEachColumn<IcebergManifestEntry>(
        version, [&](const auto& column, size_t i) {
          sdb::remote::WriteColumn(column, chunk.data[i], rows,
                                   std::identity{});
        });
      auto& file = StructVector::GetEntries(chunk.data.back());
      sdb::remote::ForEachColumn<IcebergDataFile>(
        version, absl::Overload{
                   [&](const IcebergDataFile::PartitionColumn&, size_t i) {
                     WritePartitions(file[i], rows, partition_fields);
                   },
                   [&](const auto& column, size_t i) {
                     sdb::remote::WriteColumn(column, file[i], rows,
                                              &IcebergManifestEntry::data_file);
                   },
                 });
    });
}

}  // namespace manifest_file
}  // namespace duckdb
