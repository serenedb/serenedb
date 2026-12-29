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

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <optional>

#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/struct.hpp"
#include "re2/re2.h"
#include "server/remote/iceberg/expression/transform.hpp"
#include "server/remote/iceberg/expression/value.hpp"
#include "server/remote/iceberg/metadata/avro_file.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/partition_constants.hpp"
#include "server/remote/iceberg/metadata/partition_spec.hpp"
#include "server/remote/iceberg/metadata/pending_manifest.hpp"
#include "server/remote/iceberg/planning/metadata_io/avro_scan.hpp"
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
      throw InvalidConfigurationException("Invalid Manifest Content Type");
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

IcebergManifestCounts IcebergManifestCounts::Zero() {
  IcebergManifestCounts result;
  result.added_files_count = 0;
  result.existing_files_count = 0;
  result.deleted_files_count = 0;
  result.added_rows_count = 0;
  result.existing_rows_count = 0;
  result.deleted_rows_count = 0;
  return result;
}

void IcebergManifestFile::SetCountsFromEntries(
  std::span<const IcebergManifestEntry> entries) {
  counts = IcebergManifestCounts::Zero();
  auto& manifest_counts = *counts;
  for (const auto& entry : entries) {
    switch (entry.status) {
      case IcebergManifestEntryStatusType::ADDED:
        (*manifest_counts.added_files_count)++;
        *manifest_counts.added_rows_count += entry.data_file.record_count;
        break;
      case IcebergManifestEntryStatusType::EXISTING:
        (*manifest_counts.existing_files_count)++;
        *manifest_counts.existing_rows_count += entry.data_file.record_count;
        break;
      case IcebergManifestEntryStatusType::DELETED:
        (*manifest_counts.deleted_files_count)++;
        *manifest_counts.deleted_rows_count += entry.data_file.record_count;
        break;
      default:
        throw InvalidConfigurationException("Invalid manifest entry status");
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
                              idx_t& files_count, idx_t& rows_count)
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

  idx_t& files_count;
  idx_t& rows_count;
};

static IcebergManifestEntryMetrics GetManifestEntryMetrics(
  IcebergManifestMetrics& metrics, IcebergManifestFile& manifest_file,
  IcebergManifestEntryStatusType direction) {
  D_ASSERT(direction != IcebergManifestEntryStatusType::EXISTING);
  D_ASSERT(manifest_file.counts && manifest_file.counts->Complete());
  auto& counts = *manifest_file.counts;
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
      throw InvalidConfigurationException(
        "Encountered data_file.content == DATA in DELETE manifest");
    }
  }
}

static void CollectDataManifestMetrics(
  const IcebergManifestEntry& manifest_entry,
  IcebergManifestEntryMetrics& metrics) {
  auto& data_file = manifest_entry.data_file;
  if (data_file.content != IcebergManifestEntryContentType::DATA) {
    throw InvalidConfigurationException(
      "Encountered data_file.content != DATA in DATA manifest");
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
  IcebergManifestListEntry manifest_list_entry(IcebergManifestFile{""},
                                               manifest_metadata);
  auto manifest_content = manifest_metadata.content;
  auto manifest_partition_spec_id = manifest_metadata.partition_spec_id;
  auto& manifest_file = manifest_list_entry.file;
  manifest_file.manifest_length = 0;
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
        auto& counts = *manifest_file.counts;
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
    throw InvalidConfigurationException(absl::StrCat(
      "Cannot find partition spec with id ", manifest_partition_spec_id));
  }
  auto& partition_spec = partition_spec_it->second;
  if (partition_spec.IsPartitioned()) {
    auto& target_schema =
      table_metadata.GetSchemaFromId(manifest_metadata.schema_id);
    manifest_file.partitions.Create(table_metadata, target_schema,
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

void ManifestPartitions::Create(
  const IcebergTableMetadata& metadata, const IcebergTableSchema& target_schema,
  const IcebergPartitionSpec& partition_spec,
  std::span<const IcebergManifestEntry> manifest_entries) {
  if (manifest_entries.empty() || partition_spec.fields.empty()) {
    return;
  }

  // Check if any entry has partition info
  for (auto& entry : manifest_entries) {
    if (entry.data_file.partition_info.empty()) {
      throw InvalidInputException(
        "Manifest file contains entries without partition info even though "
        "there is a partition spec");
    }
  }

  has_partitions = true;

  field_summary.resize(partition_spec.fields.size());
  for (idx_t i = 0; i < partition_spec.fields.size(); i++) {
    const auto& field = partition_spec.fields[i];
    auto& summary = field_summary[i];
    const auto type = field.transform.GetSerializedType(
      IcebergPartitionConstants::GetSourceType(field, target_schema, metadata));
    Value min_value;
    Value max_value;
    for (const auto& entry : manifest_entries) {
      const auto* value = FindPartitionValue(entry.data_file.partition_info,
                                             field.partition_field_id);
      if (!value || value->IsNull()) {
        summary.contains_null = true;
        continue;
      }
      auto typed_value = value->DefaultCastAs(type);
      if (min_value.IsNull() || typed_value < min_value) {
        min_value = typed_value;
      }
      if (max_value.IsNull() || typed_value > max_value) {
        max_value = std::move(typed_value);
      }
    }
    const auto serialize = [&](const Value& value, SerializeBound bound) {
      if (!value.IsNull()) {
        const auto result = IcebergValue::SerializeValue(value, type, bound);
        if (result.HasValue()) {
          return result.GetValue();
        }
      }
      return Value(LogicalType::BLOB);
    };
    summary.lower_bound = serialize(min_value, SerializeBound::LOWER_BOUND);
    summary.upper_bound = serialize(max_value, SerializeBound::UPPER_BOUND);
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
namespace {

using FieldSummaryListWriter = VectorWriter<
  VectorListType<VectorStructType<bool, bool, string_t, string_t>>>;

static void WritePartitions(FieldSummaryListWriter& writer,
                            const ManifestPartitions& partitions) {
  if (!partitions.has_partitions) {
    writer.WriteNull();
    return;
  }
  auto summaries = writer.WriteList(partitions.field_summary.size());
  auto it = partitions.field_summary.begin();
  for (auto& summary_writer : summaries) {
    auto& summary = *it++;
    summary_writer.WriteValue(
      [&](auto& contains_null_writer, auto& contains_nan_writer,
          auto& lower_bound_writer, auto& upper_bound_writer) {
        contains_null_writer.WriteValue(summary.contains_null);
        WriteOptional(contains_nan_writer, summary.contains_nan);
        WriteBlob(lower_bound_writer, summary.lower_bound);
        WriteBlob(upper_bound_writer, summary.upper_bound);
      });
  }
}

template<typename T>
static void WriteManifestCount(VectorWriter<T>& writer,
                               const std::optional<idx_t>& count, bool required,
                               const char* name) {
  if (required && !count) {
    throw InvalidConfigurationException("manifest_file.%s is not set", name);
  }
  WriteOptional(writer, count);
}

struct ManifestListVectorWriters {
  explicit ManifestListVectorWriters(DataChunk& data, idx_t row_count,
                                     bool counts_required_p)
    : manifest_path(data.data[ManifestListColumn::ManifestPath], row_count, 0),
      manifest_length(data.data[ManifestListColumn::ManifestLength], row_count,
                      0),
      partition_spec_id(data.data[ManifestListColumn::PartitionSpecId],
                        row_count, 0),
      added_snapshot_id(data.data[ManifestListColumn::AddedSnapshotId],
                        row_count, 0),
      added_files_count(data.data[ManifestListColumn::AddedFilesCount],
                        row_count, 0),
      existing_files_count(data.data[ManifestListColumn::ExistingFilesCount],
                           row_count, 0),
      deleted_files_count(data.data[ManifestListColumn::DeletedFilesCount],
                          row_count, 0),
      added_rows_count(data.data[ManifestListColumn::AddedRowsCount], row_count,
                       0),
      existing_rows_count(data.data[ManifestListColumn::ExistingRowsCount],
                          row_count, 0),
      deleted_rows_count(data.data[ManifestListColumn::DeletedRowsCount],
                         row_count, 0),
      partitions(data.data[ManifestListColumn::Partitions], row_count, 0),
      counts_required(counts_required_p) {
    if (data.ColumnCount() > ManifestListColumn::Content) {
      content.emplace(data.data[ManifestListColumn::Content], row_count, 0);
      sequence_number.emplace(data.data[ManifestListColumn::SequenceNumber],
                              row_count, 0);
      min_sequence_number.emplace(
        data.data[ManifestListColumn::MinSequenceNumber], row_count, 0);
    }
    if (data.ColumnCount() > ManifestListColumn::FirstRowId) {
      first_row_id.emplace(data.data[ManifestListColumn::FirstRowId], row_count,
                           0);
    }
  }

  void WriteRow(const IcebergManifestFile& manifest, idx_t& next_row_id) {
    manifest_path.WriteValue(string_t(manifest.manifest_path));
    manifest_length.WriteValue(manifest.manifest_length);
    partition_spec_id.WriteValue(manifest.partition_spec_id);
    if (!manifest.added_snapshot_id) {
      throw InvalidConfigurationException(
        "manifest_file.added_snapshot_id is not set");
    }
    added_snapshot_id.WriteValue(*manifest.added_snapshot_id);
    IcebergManifestCounts empty_counts;
    auto& counts = manifest.counts ? *manifest.counts : empty_counts;
    WriteManifestCount(added_files_count, counts.added_files_count,
                       counts_required, "added_files_count");
    WriteManifestCount(existing_files_count, counts.existing_files_count,
                       counts_required, "existing_files_count");
    WriteManifestCount(deleted_files_count, counts.deleted_files_count,
                       counts_required, "deleted_files_count");
    WriteManifestCount(added_rows_count, counts.added_rows_count,
                       counts_required, "added_rows_count");
    WriteManifestCount(existing_rows_count, counts.existing_rows_count,
                       counts_required, "existing_rows_count");
    WriteManifestCount(deleted_rows_count, counts.deleted_rows_count,
                       counts_required, "deleted_rows_count");
    WritePartitions(partitions, manifest.partitions);

    if (content) {
      content->WriteValue(static_cast<int32_t>(manifest.content));
      if (!manifest.sequence_number) {
        throw InvalidConfigurationException(
          "manifest_file.sequence_number is not set");
      }
      sequence_number->WriteValue(*manifest.sequence_number);
      if (!manifest.min_sequence_number) {
        min_sequence_number->WriteValue(int64_t(-1));
      } else {
        min_sequence_number->WriteValue(*manifest.min_sequence_number);
      }
    }

    if (!first_row_id) {
      return;
    }
    auto row_id = manifest.first_row_id;
    if (!row_id && manifest.content == IcebergManifestContentType::DATA) {
      if (!manifest.counts || !manifest.counts->added_rows_count ||
          !manifest.counts->existing_rows_count) {
        throw InvalidConfigurationException(
          "manifest_file row counts are not set");
      }
      row_id = static_cast<int64_t>(next_row_id);
      next_row_id += *manifest.counts->added_rows_count;
      next_row_id += *manifest.counts->existing_rows_count;
    }
    WriteOptional(*first_row_id, row_id);
  }

 private:
  VectorWriter<string_t> manifest_path;
  VectorWriter<int64_t> manifest_length;
  VectorWriter<int32_t> partition_spec_id;
  VectorWriter<int64_t> added_snapshot_id;
  VectorWriter<int32_t> added_files_count;
  VectorWriter<int32_t> existing_files_count;
  VectorWriter<int32_t> deleted_files_count;
  VectorWriter<int64_t> added_rows_count;
  VectorWriter<int64_t> existing_rows_count;
  VectorWriter<int64_t> deleted_rows_count;
  FieldSummaryListWriter partitions;
  std::optional<VectorWriter<int32_t>> content;
  std::optional<VectorWriter<int64_t>> sequence_number;
  std::optional<VectorWriter<int64_t>> min_sequence_number;
  std::optional<VectorWriter<int64_t>> first_row_id;
  bool counts_required;
};

}  // namespace

void WriteToFile(const IcebergTableMetadata& table_metadata,
                 const IcebergManifestList& manifest_list,
                 ClientContext& context) {
  const auto& manifests = manifest_list.GetManifestFilesConst();
  const auto fields = ManifestListFields(table_metadata.iceberg_version);
  idx_t next_row_id = table_metadata.next_row_id.value_or(0);
  WriteAvroFile(context, table_metadata,
                {
                  .path = manifest_list.GetPath(),
                  .root_name = "manifest_file",
                  .fields = fields,
                  .metadata = {},
                },
                manifests.size(),
                [&](DataChunk& chunk, idx_t offset, idx_t count) {
                  ManifestListVectorWriters writers(
                    chunk, count, table_metadata.iceberg_version >= kIcebergV2);
                  for (idx_t i = 0; i < count; i++) {
                    writers.WriteRow(manifests[offset + i].file, next_row_id);
                  }
                });
}

}  // namespace manifest_list

void IcebergManifestList::LoadManifestFiles(
  const IcebergSnapshotScanInfo& snapshot_info,
  const IcebergTableMetadata& metadata, ClientContext& context,
  std::vector<IcebergManifestListEntry>& result,
  const std::string& iceberg_path, const IcebergOptions& options) {
  auto& snapshot = *snapshot_info.snapshot;
  if (!snapshot.manifests.empty()) {
    irs::containers::ReserveMore(result, snapshot.manifests.size());
    for (auto& manifest_path : snapshot.manifests) {
      IcebergManifestFile manifest_file(manifest_path);
      manifest_file.manifest_length = 0;
      manifest_file.partition_spec_id = metadata.default_spec_id;
      manifest_file.content = IcebergManifestContentType::DATA;
      manifest_file.sequence_number = 0;
      manifest_file.min_sequence_number = 0;
      manifest_file.added_snapshot_id = snapshot.snapshot_id;
      result.emplace_back(std::move(manifest_file));
    }
    return;
  }
  if (snapshot.manifest_list.empty()) {
    throw InvalidConfigurationException(
      "Snapshot must contain either 'manifest-list' or 'manifests'");
  }

  AvroScan::ScanManifestList(
    snapshot_info, metadata, context,
    options.allow_moved_paths
      ? IcebergUtils::GetFullPath(iceberg_path, metadata.location,
                                  snapshot.manifest_list)
      : snapshot.manifest_list,
    result)
    ->ReadAll();
}

std::unique_ptr<IcebergManifestList> IcebergManifestList::Load(
  const std::string& iceberg_path, const IcebergTableMetadata& metadata,
  const IcebergSnapshotScanInfo& snapshot_info, ClientContext& context,
  const IcebergOptions& options) {
  auto& snapshot = *snapshot_info.snapshot;
  if (!snapshot.snapshot_id) {
    throw InvalidConfigurationException("snapshot.snapshot_id is not set");
  }
  if (!snapshot.sequence_number) {
    throw InvalidConfigurationException("snapshot.sequence_number is not set");
  }
  auto ret = std::make_unique<IcebergManifestList>(
    *snapshot.snapshot_id, *snapshot.sequence_number, snapshot.manifest_list);

  LoadManifestFiles(snapshot_info, metadata, context, ret->manifest_entries,
                    iceberg_path, options);

  //! Read all manifest files, producing 'manifest_entry' items
  AvroScan::ScanManifest(snapshot_info, ret->manifest_entries, options,
                         iceberg_path, metadata, context)
    ->ReadAll();
  return ret;
}

}  // namespace duckdb
