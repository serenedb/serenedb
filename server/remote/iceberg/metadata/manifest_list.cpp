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

#include "server/remote/iceberg/metadata/manifest_list.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <optional>

#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/expression/transform.hpp"
#include "server/remote/iceberg/expression/value.hpp"
#include "server/remote/iceberg/metadata/avro_codec.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/partition_spec.hpp"
#include "server/remote/iceberg/metadata/pending_manifest.hpp"
#include "server/remote/iceberg/planning/metadata_io/avro_scan.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_list_reader.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_reader.hpp"
#include "server/remote/iceberg/utils.hpp"

namespace duckdb {

std::string_view IcebergManifestContentTypeToString(
  IcebergManifestContentType type) {
  switch (type) {
    case IcebergManifestContentType::DATA:
      return "DATA";
    case IcebergManifestContentType::DELETE:
      return "DELETE";
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Invalid Manifest Content Type"));
  }
}

IcebergManifestMetadata IcebergManifestMetadata::FromTableMetadata(
  const IcebergTableMetadata& table_metadata,
  IcebergManifestContentType content,
  std::optional<int32_t> partition_spec_id) {
  return IcebergManifestMetadata(
    table_metadata.GetCurrentSchemaId(),
    partition_spec_id ? *partition_spec_id
                      : NumericCast<int32_t>(table_metadata.default_spec_id),
    NumericCast<int32_t>(table_metadata.iceberg_version), content);
}

child_list_t<Value> GetManifestMetadata(
  const IcebergTableMetadata& table_metadata,
  const IcebergManifestMetadata& manifest_metadata) {
  const auto schema_id = manifest_metadata.schema_id;
  const auto partition_spec_id = manifest_metadata.partition_spec_id;

  JSONWriter writer;
  writer.SetRoot(
    table_metadata.GetSchemaFromId(schema_id).ToRESTObject().ToJSON(writer));

  auto partition_spec = table_metadata.FindPartitionSpecById(partition_spec_id);
  if (!partition_spec) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Cannot find partition spec with id ", partition_spec_id));
  }
  return {
    {"schema", writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN)},
    {"schema-id", absl::StrCat(schema_id)},
    {"partition-spec", partition_spec->FieldsToJSONString()},
    {"partition-spec-id", absl::StrCat(partition_spec_id)},
    {"format-version", absl::StrCat(manifest_metadata.format_version)},
    {"content", manifest_metadata.content == IcebergManifestContentType::DATA
                  ? "data"
                  : "deletes"},
  };
}

void IcebergManifestFile::SetCountsFromEntries(
  std::span<const IcebergManifestEntry> entries) {
  counts = IcebergManifestCounts::Zero();
  for (const auto& entry : entries) {
    switch (entry.status) {
      case IcebergManifestEntryStatusType::ADDED:
        (*counts.added_files_count)++;
        *counts.added_rows_count += entry.data_file.record_count;
        break;
      case IcebergManifestEntryStatusType::EXISTING:
        (*counts.existing_files_count)++;
        *counts.existing_rows_count += entry.data_file.record_count;
        break;
      case IcebergManifestEntryStatusType::DELETED:
        (*counts.deleted_files_count)++;
        *counts.deleted_rows_count += entry.data_file.record_count;
        break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                        ERR_MSG("Invalid manifest entry status"));
    }
  }
}

namespace {

struct IcebergManifestEntryMetrics {
 public:
  IcebergManifestEntryMetrics(int64_t& position_deletes,
                              int64_t& deletion_vectors,
                              int64_t& equality_deletes,
                              int64_t& position_delete_files,
                              int64_t& equality_delete_files,
                              int64_t& delete_files, int64_t& data_files,
                              int64_t& records, int64_t& files_size,
                              uint32_t& files_count, idx_t& rows_count)
    : position_deletes(position_deletes),
      deletion_vectors(deletion_vectors),
      equality_deletes(equality_deletes),
      position_delete_files(position_delete_files),
      equality_delete_files(equality_delete_files),
      delete_files(delete_files),
      data_files(data_files),
      records(records),
      files_size(files_size),
      files_count(files_count),
      rows_count(rows_count) {}

 public:
  int64_t& position_deletes;       //! added|removed-position-deletes
  int64_t& deletion_vectors;       //! added|removed-dvs
  int64_t& equality_deletes;       //! added|removed-equality-deletes
  int64_t& position_delete_files;  //! added|removed-position-delete-files
  int64_t& equality_delete_files;  //! added|removed-equality-delete-files
  int64_t& delete_files;           //! added|removed-delete-files
  int64_t& data_files;             //! added|deleted-data-files
  int64_t& records;                //! added|deleted-records
  int64_t& files_size;             //! added|removed-files-size

  uint32_t& files_count;
  idx_t& rows_count;
};

static IcebergManifestEntryMetrics GetManifestEntryMetrics(
  IcebergManifestMetrics& metrics, IcebergManifestFile& manifest_file,
  IcebergManifestEntryStatusType direction) {
  D_ASSERT(direction != IcebergManifestEntryStatusType::EXISTING);
  auto& counts = manifest_file.counts;
  D_ASSERT(counts.Complete());
  if (direction == IcebergManifestEntryStatusType::ADDED) {
    return IcebergManifestEntryMetrics(
      metrics.added_position_deletes, metrics.added_deletion_vectors,
      metrics.added_equality_deletes, metrics.added_position_delete_files,
      metrics.added_equality_delete_files, metrics.added_delete_files,
      metrics.added_data_files, metrics.added_records, metrics.added_files_size,
      *counts.added_files_count, *counts.added_rows_count);
  } else {
    return IcebergManifestEntryMetrics(
      metrics.removed_position_deletes, metrics.removed_deletion_vectors,
      metrics.removed_equality_deletes, metrics.removed_position_delete_files,
      metrics.removed_equality_delete_files, metrics.removed_delete_files,
      metrics.deleted_data_files, metrics.deleted_records,
      metrics.removed_files_size, *counts.deleted_files_count,
      *counts.deleted_rows_count);
  }
}

}  // namespace

static void CollectDeleteManifestMetrics(
  const IcebergManifestEntry& manifest_entry,
  IcebergManifestEntryMetrics& metrics) {
  auto& data_file = manifest_entry.data_file;
  metrics.files_count++;
  metrics.rows_count += data_file.record_count;
  metrics.delete_files++;
  switch (data_file.content) {
    case IcebergManifestEntryContentType::EQUALITY_DELETES: {
      metrics.equality_delete_files++;
      metrics.equality_deletes += data_file.record_count;
      break;
    }
    case IcebergManifestEntryContentType::POSITION_DELETES: {
      metrics.position_deletes += data_file.record_count;
      if (data_file.IsDeletionVector()) {
        metrics.deletion_vectors++;
      } else {
        metrics.position_delete_files++;
      }
      break;
    }
    case IcebergManifestEntryContentType::DATA: {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Encountered data_file.content == DATA in DELETE manifest"));
    }
  }
}

static void CollectDataManifestMetrics(
  const IcebergManifestEntry& manifest_entry,
  IcebergManifestEntryMetrics& metrics) {
  auto& data_file = manifest_entry.data_file;
  if (data_file.content != IcebergManifestEntryContentType::DATA) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Encountered data_file.content != DATA in DATA manifest"));
  }
  metrics.files_count++;
  metrics.rows_count += data_file.record_count;

  metrics.data_files++;
  metrics.records += data_file.record_count;
}

static IcebergManifestListEntry CreateManifestListEntry(
  sequence_number_t sequence_number, const IcebergTableMetadata& table_metadata,
  const IcebergManifestMetadata& manifest_metadata,
  std::vector<IcebergManifestEntry>&& manifest_entries, int64_t& next_row_id,
  bool assign_row_ids) {
  IcebergManifestListEntry manifest_list_entry(IcebergManifestFile{},
                                               manifest_metadata);
  auto manifest_content = manifest_metadata.content;
  auto manifest_partition_spec_id = manifest_metadata.partition_spec_id;
  auto& manifest_file = manifest_list_entry.file;
  if (assign_row_ids && manifest_content == IcebergManifestContentType::DATA) {
    //! 'first_row_id' is only assigned to data manifests (row lineage), deletes
    //! manifests leave it null
    manifest_file.first_row_id = next_row_id;
  }

  manifest_file.content = manifest_content;
  manifest_file.sequence_number = sequence_number;
  manifest_file.counts = IcebergManifestCounts::Zero();
  manifest_file.partition_spec_id = manifest_partition_spec_id;

  manifest_list_entry.metrics.emplace();
  auto& metrics = *manifest_list_entry.metrics;

  //! Add the files to the manifest
  for (auto& manifest_entry : manifest_entries) {
    auto& data_file = manifest_entry.data_file;

    if (data_file.content == IcebergManifestEntryContentType::DATA) {
      next_row_id += data_file.record_count;
    }

    do {
      if (manifest_entry.status == IcebergManifestEntryStatusType::EXISTING) {
        auto& counts = manifest_file.counts;
        (*counts.existing_files_count)++;
        *counts.existing_rows_count += data_file.record_count;
        break;
      }
      auto entry_metrics =
        GetManifestEntryMetrics(metrics, manifest_file, manifest_entry.status);

      //! Gather 'added-files-size' and 'removed-files-size' metrics
      auto new_files_size = IcebergUtils::AddFileSizeChecked(
        entry_metrics.files_size, data_file.GetContentSizeInBytes());
      entry_metrics.files_size = new_files_size;

      if (manifest_metadata.content == IcebergManifestContentType::DATA) {
        CollectDataManifestMetrics(manifest_entry, entry_metrics);
      } else {
        CollectDeleteManifestMetrics(manifest_entry, entry_metrics);
      }
    } while (false);

    auto entry_data_seq = manifest_entry.GetSequenceNumber(manifest_file);
    if (!manifest_file.min_sequence_number ||
        entry_data_seq < *manifest_file.min_sequence_number) {
      manifest_file.min_sequence_number = entry_data_seq;
    }
  }
  //! NOTE: this gets assigned when the manifest is added to a manifest list
  manifest_file.added_snapshot_id = std::nullopt;

  // Compute partition field summaries (upper/lower bounds) for the manifest
  // list entry Rewrites can use a historical spec even when the table's current
  // spec is unpartitioned.
  auto partition_spec_it =
    table_metadata.partition_specs.find(manifest_partition_spec_id);
  if (partition_spec_it == table_metadata.partition_specs.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Cannot find partition spec with id ",
                            manifest_partition_spec_id));
  }
  auto& partition_spec = partition_spec_it->second;
  if (partition_spec.IsPartitioned()) {
    auto& target_schema =
      table_metadata.GetSchemaFromId(manifest_metadata.schema_id);
    manifest_file.SetPartitionsFromEntries(table_metadata, target_schema,
                                           partition_spec, manifest_entries);
  }

  auto& stored_entries = manifest_list_entry.GetOrCreateManifestEntries();
  stored_entries.insert(stored_entries.end(),
                        std::make_move_iterator(manifest_entries.begin()),
                        std::make_move_iterator(manifest_entries.end()));
  return manifest_list_entry;
}

IcebergManifestListEntry IcebergManifestListEntry::CreateFromEntries(
  FileSystem& fs, sequence_number_t sequence_number,
  const IcebergTableMetadata& table_metadata,
  const IcebergManifestMetadata& manifest_metadata,
  std::vector<IcebergManifestEntry>&& manifest_entries, int64_t& next_row_id) {
  auto result =
    CreateManifestListEntry(sequence_number, table_metadata, manifest_metadata,
                            std::move(manifest_entries), next_row_id,
                            table_metadata.iceberg_version >= 3);
  auto uuid = UUID::ToString(UUID::GenerateRandomUUID());
  result.file.manifest_path = fs.JoinPath(table_metadata.GetMetadataPath(fs),
                                          absl::StrCat(uuid, "-m0.avro"));
  return result;
}

IcebergManifestListEntry IcebergPendingManifest::CreateScanEntry(
  const IcebergTableMetadata& table_metadata, sequence_number_t sequence_number,
  int64_t& next_row_id) const {
  auto copied_entries = entries;
  return CreateManifestListEntry(sequence_number, table_metadata, metadata,
                                 std::move(copied_entries), next_row_id,
                                 metadata.format_version >= 3);
}

void IcebergManifestFile::SetPartitionsFromEntries(
  const IcebergTableMetadata& metadata, const IcebergTableSchema& target_schema,
  const IcebergPartitionSpec& partition_spec,
  std::span<const IcebergManifestEntry> manifest_entries) {
  if (manifest_entries.empty() || partition_spec.fields.empty()) {
    return;
  }

  // Check if any entry has partition info
  for (auto& entry : manifest_entries) {
    if (entry.data_file.partition_info.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Manifest file contains entries without partition info even "
                "though there is a partition spec"));
    }
  }

  auto num_fields = partition_spec.fields.size();
  partitions.assign(num_fields, {.contains_nan = false});
  std::vector<Value> min_values(num_fields);
  std::vector<Value> max_values(num_fields);
  std::vector<bool> initialized(num_fields, false);

  for (auto& entry : manifest_entries) {
    auto& data_file = entry.data_file;
    auto data_extended_partition_info =
      data_file.GetExtendedPartitionInfo(metadata, target_schema);
    for (idx_t i = 0; i < num_fields; i++) {
      auto& spec_field = partition_spec.fields[i];

      // Find the partition info entry matching this field's partition_field_id
      IcebergExtendedPartitionInfo extended_partition_info;
      bool partition_info_exists = false;
      for (auto& pi : data_extended_partition_info) {
        if (pi.field_id == spec_field.partition_field_id) {
          extended_partition_info = pi;
          partition_info_exists = true;
          break;
        }
      }

      if (!partition_info_exists || extended_partition_info.value.IsNull()) {
        partitions[i].contains_null = true;
        continue;
      }

      // Get them serialized type from the DataFilePartitionInfo's transform and
      // source_type
      auto serialized_type =
        extended_partition_info.transform.GetSerializedType(
          extended_partition_info.source_type);

      // Cast the partition value (stored as VARCHAR) to the correct serialized
      // type so we can compare typed values
      auto typed_value =
        extended_partition_info.value.DefaultCastAs(serialized_type);

      if (!initialized[i]) {
        min_values[i] = typed_value;
        max_values[i] = typed_value;
        initialized[i] = true;
      } else {
        if (typed_value < min_values[i]) {
          min_values[i] = typed_value;
        }
        if (typed_value > max_values[i]) {
          max_values[i] = typed_value;
        }
      }
    }
  }

  // Serialize the min/max values as bounds
  for (idx_t i = 0; i < num_fields; i++) {
    if (!initialized[i]) {
      continue;
    }
    auto& spec_field = partition_spec.fields[i];
    // Find one IcebergPartitionInfo entry to get the type info
    IcebergExtendedPartitionInfo extended_partition_info;
    bool have_extended_partition_info = false;
    for (auto& entry : manifest_entries) {
      auto& data_file = entry.data_file;
      auto data_extended_partition_info =
        data_file.GetExtendedPartitionInfo(metadata, target_schema);
      for (auto& pi : data_extended_partition_info) {
        if (pi.field_id == spec_field.partition_field_id &&
            !pi.value.IsNull()) {
          extended_partition_info = pi;
          have_extended_partition_info = true;
          break;
        }
      }
      if (have_extended_partition_info) {
        break;
      }
    }
    D_ASSERT(have_extended_partition_info);
    auto serialized_type = extended_partition_info.transform.GetSerializedType(
      extended_partition_info.source_type);
    // min/max_values already in their partition result value types. We cast
    // those to varchar to serialize them again unless they are blob, in which
    // case we do not cast and serialize
    SerializeResult lower_result =
      SerializeResult(min_values[i].type(), min_values[i]);
    SerializeResult upper_result =
      SerializeResult(max_values[i].type(), max_values[i]);
    if (min_values[i].type() != LogicalType::BLOB &&
        max_values[i].type() != LogicalType::BLOB) {
      lower_result = IcebergValue::SerializeValue(
        min_values[i].DefaultCastAs(LogicalType::VARCHAR), min_values[i].type(),
        SerializeBound::LOWER_BOUND);
      upper_result = IcebergValue::SerializeValue(
        max_values[i].DefaultCastAs(LogicalType::VARCHAR), max_values[i].type(),
        SerializeBound::UPPER_BOUND);
    }

    if (lower_result.HasValue()) {
      partitions[i].lower_bound = lower_result.GetValue();
    }
    if (upper_result.HasValue()) {
      partitions[i].upper_bound = upper_result.GetValue();
    }
  }
}

const std::vector<IcebergManifestListEntry>&
IcebergManifestList::GetManifestFilesConst() const {
  return manifest_entries;
}

std::vector<IcebergManifestListEntry>
IcebergManifestList::GetManifestListEntries() {
  return std::move(manifest_entries);
}

namespace manifest_list {

void WriteToFile(const IcebergTableMetadata& table_metadata,
                 const IcebergManifestList& manifest_list,
                 ClientContext& context) {
  const auto version = table_metadata.iceberg_version;
  const std::span<const IcebergManifestListEntry> manifests{
    manifest_list.GetManifestFilesConst()};
  D_ASSERT(version < 3 || absl::c_all_of(
                            manifests,
                            [](const auto& manifest) {
                              return manifest.file.first_row_id ||
                                     manifest.file.content ==
                                       IcebergManifestContentType::DELETE;
                            }));
  iceberg_avro_codec::WriteAvroFile(
    context, table_metadata, manifest_list.GetPath(), "manifest_file",
    sdb::remote::SchemaOf<IcebergManifestFile>(version), {}, manifests.size(),
    [&](DataChunk& chunk, idx_t offset, idx_t count) {
      sdb::remote::ForEachColumn<IcebergManifestFile>(
        version, [&](const auto& column, size_t i) {
          sdb::remote::WriteColumn(column, chunk.data[i],
                                   manifests.subspan(offset, count),
                                   &IcebergManifestListEntry::file);
        });
    });
}

}  // namespace manifest_list

void IcebergManifestList::LoadManifestFiles(
  const IcebergSnapshotScanInfo& snapshot_info,
  const IcebergTableMetadata& metadata, ClientContext& context,
  std::vector<IcebergManifestListEntry>& result) {
  auto& snapshot = *snapshot_info.snapshot;
  if (!snapshot.manifests.empty()) {
    irs::containers::ReserveMore(result, snapshot.manifests.size());
    for (auto& manifest_path : snapshot.manifests) {
      result.emplace_back(IcebergManifestFile{
        .manifest_path = manifest_path,
        .partition_spec_id = metadata.default_spec_id,
        .sequence_number = 0,
        .min_sequence_number = 0,
        .added_snapshot_id = snapshot.snapshot_id,
      });
    }
    return;
  }
  if (snapshot.manifest_list.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Snapshot must contain either 'manifest-list' or 'manifests'"));
  }

  auto scan = AvroScan::ScanManifestList(snapshot_info, metadata, context,
                                         snapshot.manifest_list, result);
  auto manifest_list_reader =
    std::make_unique<manifest_list::ManifestListReader>(*scan);
  while (!manifest_list_reader->Finished()) {
    manifest_list_reader->Read();
  }
}

std::unique_ptr<IcebergManifestList> IcebergManifestList::Load(
  const std::string& iceberg_path, const IcebergTableMetadata& metadata,
  const IcebergSnapshotScanInfo& snapshot_info, ClientContext& context,
  const IcebergOptions& options) {
  auto& snapshot = *snapshot_info.snapshot;
  if (!snapshot.snapshot_id) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("snapshot.snapshot_id is not set"));
  }
  if (!snapshot.sequence_number) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("snapshot.sequence_number is not set"));
  }
  auto ret = std::make_unique<IcebergManifestList>(
    *snapshot.snapshot_id, *snapshot.sequence_number, snapshot.manifest_list);

  if (!snapshot.manifests.empty()) {
    LoadManifestFiles(snapshot_info, metadata, context, ret->manifest_entries);
  } else {
    auto manifest_list_full_path =
      options.allow_moved_paths
        ? IcebergUtils::GetFullPath(iceberg_path, metadata.location,
                                    snapshot.manifest_list)
        : snapshot.manifest_list;
    auto scan = AvroScan::ScanManifestList(snapshot_info, metadata, context,
                                           manifest_list_full_path,
                                           ret->manifest_entries);
    auto manifest_list_reader =
      std::make_unique<manifest_list::ManifestListReader>(*scan);
    while (!manifest_list_reader->Finished()) {
      manifest_list_reader->Read();
    }
  }

  //! Read all manifest files, producing 'manifest_entry' items
  auto manifest_scan =
    AvroScan::ScanManifest(snapshot_info, ret->manifest_entries, options,
                           iceberg_path, metadata, context);
  auto manifest_file_reader =
    std::make_unique<manifest_file::ManifestReader>(*manifest_scan);

  while (!manifest_file_reader->Finished()) {
    manifest_file_reader->Read();
  }
  return ret;
}

}  // namespace duckdb
