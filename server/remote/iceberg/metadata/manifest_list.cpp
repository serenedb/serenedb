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
#include <ranges>

#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/expression/transform.hpp"
#include "server/remote/iceberg/expression/value.hpp"
#include "server/remote/iceberg/metadata/avro_codec.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/partition_constants.hpp"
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

  auto& partition_spec = table_metadata.GetPartitionSpecById(partition_spec_id);
  return {
    {"schema", writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN)},
    {"schema-id", absl::StrCat(schema_id)},
    {"partition-spec", partition_spec.FieldsToJSONString()},
    {"partition-spec-id", absl::StrCat(partition_spec_id)},
    {"format-version", absl::StrCat(manifest_metadata.format_version)},
    {"content", manifest_metadata.content == IcebergManifestContentType::DATA
                  ? "data"
                  : "deletes"},
  };
}

void IcebergManifestCounts::Add(const IcebergManifestEntry& entry) {
  D_ASSERT(Complete());
  switch (entry.status) {
    case IcebergManifestEntryStatusType::ADDED:
      (*added_files_count)++;
      *added_rows_count += entry.data_file.record_count;
      break;
    case IcebergManifestEntryStatusType::EXISTING:
      (*existing_files_count)++;
      *existing_rows_count += entry.data_file.record_count;
      break;
    case IcebergManifestEntryStatusType::DELETED:
      (*deleted_files_count)++;
      *deleted_rows_count += entry.data_file.record_count;
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Invalid manifest entry status"));
  }
}

void IcebergManifestFile::ThrowUnknownPartitionSpec() const {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
    ERR_MSG("Manifest ", manifest_path, " references 'partition_spec_id' ",
            partition_spec_id, " which doesn't exist"));
}

void IcebergManifestFile::CheckPartitions(
  const IcebergPartitionSpec& partition_spec) const {
  if (partition_spec.fields.size() != partitions.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Manifest has ", partitions.size(),
              " 'field_summary' entries but the referenced partition spec has ",
              partition_spec.fields.size(), " fields"));
  }
}

void IcebergManifestFile::SetCountsFromEntries(
  std::span<const IcebergManifestEntry> entries) {
  counts = IcebergManifestCounts::Zero();
  for (const auto& entry : entries) {
    counts.Add(entry);
  }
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

  auto& metrics = manifest_list_entry.metrics.emplace();

  //! Add the files to the manifest
  for (auto& manifest_entry : manifest_entries) {
    auto& data_file = manifest_entry.data_file;
    const bool is_data =
      data_file.content == IcebergManifestEntryContentType::DATA;

    if (is_data) {
      next_row_id += data_file.record_count;
    }

    manifest_file.counts.Add(manifest_entry);
    if (manifest_entry.status != IcebergManifestEntryStatusType::EXISTING) {
      if (is_data != (manifest_content == IcebergManifestContentType::DATA)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("Encountered data_file.content ", is_data ? "==" : "!=",
                  " DATA in ", is_data ? "DELETE" : "DATA", " manifest"));
      }
      auto& change =
        manifest_entry.status == IcebergManifestEntryStatusType::ADDED
          ? metrics.added
          : metrics.removed;
      change.Add(data_file);
    }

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
  auto& partition_spec =
    table_metadata.GetPartitionSpecById(manifest_partition_spec_id);
  if (partition_spec.IsPartitioned()) {
    auto& target_schema =
      table_metadata.GetSchemaFromId(manifest_metadata.schema_id);
    manifest_file.SetPartitionsFromEntries(table_metadata, target_schema,
                                           partition_spec, manifest_entries);
  }

  auto& stored_entries = manifest_list_entry.GetOrCreateManifestEntries();
  stored_entries.append_range(std::views::as_rvalue(manifest_entries));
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

  partitions.assign(partition_spec.fields.size(), {.contains_nan = false});
  for (idx_t i = 0; i < partition_spec.fields.size(); i++) {
    const auto& field = partition_spec.fields[i];
    auto& summary = partitions[i];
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
      if (IcebergValue::IsNaN(typed_value)) {
        summary.contains_nan = true;
        continue;
      }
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
