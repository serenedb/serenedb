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
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <optional>
#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/remote/iceberg/expression/value.hpp"
#include "server/remote/iceberg/metadata/avro_file.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/partition_constants.hpp"

namespace duckdb {
namespace {

template<typename V>
using MapWriter = VectorWriter<VectorListType<VectorStructType<int32_t, V>>>;
template<typename T>
using ListWriter = VectorWriter<VectorListType<T>>;

void WriteMapped(VectorWriter<int64_t>& writer, int64_t value) {
  writer.WriteValue(value);
}

void WriteMapped(VectorWriter<string_t>& writer, const Value& value) {
  WriteBlob(writer, value);
}

template<typename V, typename MAP>
void WriteMap(MapWriter<V>& writer, const MAP& map) {
  std::vector<const typename MAP::value_type*> entries;
  entries.reserve(map.size());
  for (const auto& entry : map) {
    entries.push_back(&entry);
  }
  absl::c_sort(
    entries, [](const auto* a, const auto* b) { return a->first < b->first; });
  auto list = writer.WriteList(entries.size());
  auto it = entries.begin();
  for (auto& entry_writer : list) {
    const auto& entry = **it++;
    entry_writer.WriteValue([&](auto& id_writer, auto& value_writer) {
      id_writer.WriteValue(entry.first);
      WriteMapped(value_writer, entry.second);
    });
  }
}

template<typename T>
void WriteListOrNull(ListWriter<T>& writer, const std::vector<T>& values) {
  if (values.empty()) {
    writer.WriteNull();
    return;
  }
  auto list = writer.WriteList(values.size());
  auto it = values.begin();
  for (auto& entry_writer : list) {
    entry_writer.WriteValue(*it++);
  }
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
    throw InvalidInputException("Could not cast partition value %s to %s",
                                value.type().ToString(),
                                vector.GetType().ToString());
  }
  vector.SetValue(row_idx, *cast_value);
}

void WritePartitionStructRow(
  Vector& partition_vector, idx_t row_idx, const IcebergDataFile& data_file,
  std::span<const IcebergTypedPartitionField> partition_fields) {
  auto& partition_children = StructVector::GetEntries(partition_vector);
  if (partition_fields.empty()) {
    D_ASSERT(!partition_children.empty());
    FlatVector::SetNull(partition_children[0], row_idx, true);
    return;
  }
  for (idx_t i = 0; i < partition_fields.size(); i++) {
    const auto* value = FindPartitionValue(
      data_file.partition_info, partition_fields[i].field.partition_field_id);
    if (value) {
      WritePartitionValue(partition_children[i], row_idx, *value);
    } else {
      FlatVector::SetNull(partition_children[i], row_idx, true);
    }
  }
}

struct DataFileVectorWriters {
  DataFileVectorWriters(Vector& data_file, idx_t row_count,
                        int32_t format_version)
    : fields(StructVector::GetEntries(data_file)),
      file_path(fields[DataFileField::FilePath], row_count, 0),
      file_format(fields[DataFileField::FileFormat], row_count, 0),
      partition(fields[DataFileField::Partition]),
      record_count(fields[DataFileField::RecordCount], row_count, 0),
      file_size_in_bytes(fields[DataFileField::FileSizeInBytes], row_count, 0),
      column_sizes(fields[DataFileField::ColumnSizes], row_count, 0),
      value_counts(fields[DataFileField::ValueCounts], row_count, 0),
      null_value_counts(fields[DataFileField::NullValueCounts], row_count, 0),
      nan_value_counts(fields[DataFileField::NanValueCounts], row_count, 0),
      lower_bounds(fields[DataFileField::LowerBounds], row_count, 0),
      upper_bounds(fields[DataFileField::UpperBounds], row_count, 0),
      split_offsets(fields[DataFileField::SplitOffsets], row_count, 0),
      equality_ids(fields[DataFileField::EqualityIds], row_count, 0),
      sort_order_id(fields[DataFileField::SortOrderId], row_count, 0) {
    if (format_version >= kIcebergV2) {
      content.emplace(fields[DataFileField::Content], row_count, 0);
      referenced_data_file.emplace(fields[DataFileField::ReferencedDataFile],
                                   row_count, 0);
    }
    if (format_version >= kIcebergV3) {
      first_row_id.emplace(fields[DataFileField::FirstRowId], row_count, 0);
      content_offset.emplace(fields[DataFileField::ContentOffset], row_count,
                             0);
      content_size_in_bytes.emplace(fields[DataFileField::ContentSizeInBytes],
                                    row_count, 0);
    }
  }

  void WriteRow(idx_t row_idx, const IcebergDataFile& data_file,
                std::span<const IcebergTypedPartitionField> partition_fields) {
    file_path.WriteValue(string_t(data_file.file_path));
    file_format.WriteValue(string_t(data_file.file_format));
    WritePartitionStructRow(partition, row_idx, data_file, partition_fields);
    record_count.WriteValue(data_file.record_count);
    file_size_in_bytes.WriteValue(data_file.file_size_in_bytes);
    WriteMap(column_sizes, data_file.column_sizes);
    WriteMap(value_counts, data_file.value_counts);
    WriteMap(null_value_counts, data_file.null_value_counts);
    WriteMap(nan_value_counts, data_file.nan_value_counts);
    WriteMap(lower_bounds, data_file.lower_bounds);
    WriteMap(upper_bounds, data_file.upper_bounds);
    WriteListOrNull(split_offsets, data_file.split_offsets);
    WriteListOrNull(equality_ids, data_file.equality_ids);
    WriteOptional(sort_order_id, data_file.sort_order_id);
    if (content) {
      content->WriteValue(static_cast<int32_t>(data_file.content));
      WriteOptional(*referenced_data_file, data_file.referenced_data_file);
    }
    if (first_row_id) {
      WriteOptional(*first_row_id, data_file.HasFirstRowId()
                                     ? std::optional{data_file.GetFirstRowId()}
                                     : std::nullopt);
      WriteOptional(*content_offset, data_file.content_offset);
      WriteOptional(*content_size_in_bytes, data_file.content_size_in_bytes);
    }
  }

  std::span<Vector> fields;
  VectorWriter<string_t> file_path;
  VectorWriter<string_t> file_format;
  Vector& partition;
  VectorWriter<int64_t> record_count;
  VectorWriter<int64_t> file_size_in_bytes;
  MapWriter<int64_t> column_sizes;
  MapWriter<int64_t> value_counts;
  MapWriter<int64_t> null_value_counts;
  MapWriter<int64_t> nan_value_counts;
  MapWriter<string_t> lower_bounds;
  MapWriter<string_t> upper_bounds;
  ListWriter<int64_t> split_offsets;
  ListWriter<int32_t> equality_ids;
  VectorWriter<int32_t> sort_order_id;
  std::optional<VectorWriter<int32_t>> content;
  std::optional<VectorWriter<string_t>> referenced_data_file;
  std::optional<VectorWriter<int64_t>> first_row_id;
  std::optional<VectorWriter<int64_t>> content_offset;
  std::optional<VectorWriter<int64_t>> content_size_in_bytes;
};

child_list_t<Value> FileMetadataOf(const IcebergTableMetadata& table_metadata,
                                   const IcebergManifestMetadata& manifest) {
  JSONWriter writer;
  writer.SetRoot(table_metadata.GetSchemaFromId(manifest.schema_id)
                   .ToRESTObject()
                   .ToJSON(writer));
  const auto partition_spec =
    table_metadata.FindPartitionSpecById(manifest.partition_spec_id);
  if (!partition_spec) {
    throw InvalidConfigurationException(absl::StrCat(
      "Cannot find partition spec with id ", manifest.partition_spec_id));
  }
  child_list_t<Value> result;
  result.reserve(6);
  result.emplace_back("schema",
                      writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN));
  result.emplace_back("schema-id", absl::StrCat(manifest.schema_id));
  result.emplace_back("partition-spec", partition_spec->FieldsToJSONString());
  result.emplace_back("partition-spec-id",
                      absl::StrCat(manifest.partition_spec_id));
  result.emplace_back("format-version", absl::StrCat(manifest.format_version));
  result.emplace_back(
    "content",
    manifest.content == IcebergManifestContentType::DATA ? "data" : "deletes");
  return result;
}

}  // namespace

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

static const IcebergPartitionSpecField& FindPartitionField(
  const IcebergTableMetadata& metadata, uint64_t field_id) {
  for (const auto& [_, spec] : metadata.partition_specs) {
    for (const auto& field : spec.fields) {
      if (field.partition_field_id == field_id) {
        return field;
      }
    }
  }
  throw InvalidConfigurationException(
    "Partition field_id %llu not found in any partition spec", field_id);
}

std::vector<IcebergTypedPartitionField> IcebergDataFile::GetPartitionFields(
  const IcebergTableMetadata& metadata,
  const IcebergTableSchema& target_schema) const {
  std::vector<IcebergTypedPartitionField> result;
  result.reserve(partition_info.size());
  for (const auto& info : partition_info) {
    const auto& field = FindPartitionField(metadata, info.field_id);
    result.push_back({field, IcebergPartitionConstants::GetSourceType(
                               field, target_schema, metadata)});
  }
  return result;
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

std::optional<sequence_number_t> IcebergManifestEntry::ExplicitSequenceNumber()
  const {
  return sequence_number;
}

std::optional<sequence_number_t>
IcebergManifestEntry::ExplicitFileSequenceNumber() const {
  return file_sequence_number;
}

sequence_number_t IcebergManifestEntry::GetSequenceNumber(
  const IcebergManifestFile& manifest_file) const {
  if (!sequence_number) {
    if (status != IcebergManifestEntryStatusType::ADDED) {
      throw InvalidConfigurationException(
        "'manifest_entry.sequence_number' is only allowed to be NULL for ADDED "
        "entries");
    }
    if (!manifest_file.sequence_number) {
      throw InvalidConfigurationException(
        "'manifest_file.sequence_number' is not set");
    }
    return *manifest_file.sequence_number;
  }
  return *sequence_number;
}

sequence_number_t IcebergManifestEntry::GetFileSequenceNumber(
  const IcebergManifestFile& manifest_file) const {
  if (!file_sequence_number) {
    if (status != IcebergManifestEntryStatusType::ADDED) {
      throw InvalidConfigurationException(
        "'manifest_entry.file_sequence_number' is only allowed to be NULL for "
        "ADDED entries");
    }
    if (!manifest_file.sequence_number) {
      throw InvalidConfigurationException(
        "'manifest_file.sequence_number' is not set");
    }
    return *manifest_file.sequence_number;
  }
  return *file_sequence_number;
}

void IcebergManifestEntry::SetSnapshotId(std::optional<int64_t> value) {
  snapshot_id = value;
}

bool IcebergManifestEntry::HasSnapshotId() const { return !!snapshot_id; }

int64_t IcebergManifestEntry::GetSnapshotId() const {
  D_ASSERT(HasSnapshotId());
  return *snapshot_id;
}

std::optional<int64_t> IcebergManifestEntry::GetSnapshotId(
  const IcebergManifestFile& manifest_file) const {
  if (snapshot_id) {
    return snapshot_id;
  }
  return manifest_file.added_snapshot_id;
}

namespace manifest_file {

idx_t WriteToFile(const IcebergTableMetadata& table_metadata,
                  const IcebergManifestListEntry& manifest_entry,
                  ClientContext& context) {
  auto& manifest_file = manifest_entry.file;
  if (!manifest_entry.manifest_metadata) {
    throw InternalException(
      "Manifest entry for '%s' is missing typed manifest metadata",
      manifest_file.manifest_path);
  }
  const auto& metadata = *manifest_entry.manifest_metadata;
  const auto& entries = manifest_entry.GetManifestEntries();
  D_ASSERT(!entries.empty());
  //! NOTE: all entries in the file should have the same schema, otherwise it
  //! can't be in the same manifest file anyways
  const auto partition_fields = entries.front().data_file.GetPartitionFields(
    table_metadata, table_metadata.GetSchemaFromId(metadata.schema_id));
  const auto fields = ManifestFields(metadata.format_version,
                                     PartitionFieldToWrite(partition_fields));
  return WriteAvroFile(
    context, table_metadata,
    {
      .path = manifest_file.manifest_path,
      .root_name = "manifest_entry",
      .fields = fields,
      .metadata = FileMetadataOf(table_metadata, metadata),
    },
    entries.size(), [&](DataChunk& chunk, idx_t offset, idx_t count) {
      VectorWriter<int32_t> status(chunk.data[ManifestColumn::Status], count,
                                   0);
      VectorWriter<int64_t> snapshot_id(chunk.data[ManifestColumn::SnapshotId],
                                        count, 0);
      VectorWriter<int64_t> sequence_number(
        chunk.data[ManifestColumn::SequenceNumber], count, 0);
      VectorWriter<int64_t> file_sequence_number(
        chunk.data[ManifestColumn::FileSequenceNumber], count, 0);
      DataFileVectorWriters data_file(chunk.data[ManifestColumn::DataFile],
                                      count, metadata.format_version);
      for (idx_t i = 0; i < count; i++) {
        const auto& entry = entries[offset + i];
        status.WriteValue(static_cast<int32_t>(entry.status));
        //! SPEC: Snapshot id where the file was added, or deleted if status is
        //! 2. Inherited when null.
        WriteOptional(snapshot_id, entry.HasSnapshotId()
                                     ? std::optional{entry.GetSnapshotId()}
                                     : std::nullopt);
        if (entry.status == IcebergManifestEntryStatusType::ADDED) {
          WriteOptional(sequence_number, entry.ExplicitSequenceNumber());
          WriteOptional(file_sequence_number,
                        entry.ExplicitFileSequenceNumber());
        } else {
          sequence_number.WriteValue(entry.GetSequenceNumber(manifest_file));
          file_sequence_number.WriteValue(
            entry.GetFileSequenceNumber(manifest_file));
        }
        data_file.WriteRow(i, entry.data_file, partition_fields);
      }
    });
}

}  // namespace manifest_file
}  // namespace duckdb
