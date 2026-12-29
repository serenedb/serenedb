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

#include "server/remote/iceberg/planning/metadata_io/manifest_reader.hpp"

#include <absl/algorithm/container.h>

#include <optional>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/remote/iceberg/metadata/avro_fields.hpp"
#include "server/remote/iceberg/planning/metadata_io/read_field.hpp"

namespace duckdb {
namespace {

using CountsColumn = VectorListType<VectorStructType<int32_t, int64_t>>;
using BoundsColumn = VectorListType<VectorStructType<int32_t, string_t>>;

irs::containers::FlatHashMap<int32_t, Value> ReadBounds(
  const VectorIterator<BoundsColumn>::ValueEntry& entry) {
  irs::containers::FlatHashMap<int32_t, Value> bounds;
  if (!entry.IsValid()) {
    return bounds;
  }
  bounds.reserve(entry.GetListLength());
  for (const auto bound : entry.GetChildValues()) {
    bounds[bound.template GetChildValue<0>().GetValueUnsafe()] =
      ReadBlobField(bound.template GetChildValue<1>());
  }
  return bounds;
}

irs::containers::FlatHashMap<int32_t, int64_t> ReadCounts(
  const char* name, const VectorIterator<CountsColumn>::ValueEntry& entry) {
  irs::containers::FlatHashMap<int32_t, int64_t> counts;
  if (!entry.IsValid()) {
    return counts;
  }
  counts.reserve(entry.GetListLength());
  for (const auto count : entry.GetChildValues()) {
    const auto id = count.template GetChildValue<0>().GetValueUnsafe();
    const auto value = count.template GetChildValue<1>();
    if (!value.IsValid()) {
      throw InvalidConfigurationException(
        "'%s' map's value for key '%d' is NULL", name, id);
    }
    counts[id] = value.GetValueUnsafe();
  }
  return counts;
}

template<typename T>
std::vector<T> ReadList(
  const char* name,
  const typename VectorIterator<VectorListType<T>>::ValueEntry& entry) {
  std::vector<T> result;
  if (!entry.IsValid()) {
    return result;
  }
  result.reserve(entry.GetListLength());
  for (const auto value : entry.GetChildValues()) {
    if (!value.IsValid()) {
      throw InvalidConfigurationException("'%s' list contains NULL", name);
    }
    result.push_back(value.GetValueUnsafe());
  }
  return result;
}

}  // namespace

void ReadManifestChunk(
  DataChunk& chunk,
  const std::map<idx_t, LogicalType>& partition_field_id_to_type,
  const IcebergManifestMetadata& metadata,
  const IcebergPartitionSpec& partition_spec, int32_t table_format_version,
  std::vector<IcebergManifestEntry>& result) {
  const idx_t count = chunk.size();
  const auto manifest_format_version = metadata.format_version;
  if (manifest_format_version > table_format_version) {
    throw InvalidConfigurationException(
      "Manifest file has format-version %d, which is newer than the table's "
      "format-version %d",
      manifest_format_version, table_format_version);
  }

  //! Setup logic
  const auto status_entries =
    chunk.data[ManifestColumn::Status].Values<int32_t>();
  const auto snapshot_id_entries =
    chunk.data[ManifestColumn::SnapshotId].Values<int64_t>();
  const auto sequence_number_entries =
    chunk.data[ManifestColumn::SequenceNumber].Values<int64_t>();
  const auto file_sequence_number_entries =
    chunk.data[ManifestColumn::FileSequenceNumber].Values<int64_t>();

  auto& fields = StructVector::GetEntries(chunk.data[ManifestColumn::DataFile]);
  const auto file_path_entries =
    fields[DataFileField::FilePath].Values<string_t>();
  const auto file_format_entries =
    fields[DataFileField::FileFormat].Values<string_t>();
  auto& partition = fields[DataFileField::Partition];
  const auto record_count_entries =
    fields[DataFileField::RecordCount].Values<int64_t>();
  const auto file_size_in_bytes_entries =
    fields[DataFileField::FileSizeInBytes].Values<int64_t>();
  const auto column_sizes_entries =
    fields[DataFileField::ColumnSizes].Values<CountsColumn>();
  const auto value_counts_entries =
    fields[DataFileField::ValueCounts].Values<CountsColumn>();
  const auto null_value_counts_entries =
    fields[DataFileField::NullValueCounts].Values<CountsColumn>();
  const auto nan_value_counts_entries =
    fields[DataFileField::NanValueCounts].Values<CountsColumn>();
  const auto lower_bounds_entries =
    fields[DataFileField::LowerBounds].Values<BoundsColumn>();
  const auto upper_bounds_entries =
    fields[DataFileField::UpperBounds].Values<BoundsColumn>();
  const auto split_offsets_entries =
    fields[DataFileField::SplitOffsets].Values<VectorListType<int64_t>>();
  const auto equality_ids_entries =
    fields[DataFileField::EqualityIds].Values<VectorListType<int32_t>>();
  const auto sort_order_id_entries =
    fields[DataFileField::SortOrderId].Values<int32_t>();

  std::optional<VectorIterator<int32_t>> content_entries;
  std::optional<VectorIterator<string_t>> referenced_data_file_entries;
  if (manifest_format_version >= kIcebergV2) {
    content_entries.emplace(fields[DataFileField::Content].Values<int32_t>());
    referenced_data_file_entries.emplace(
      fields[DataFileField::ReferencedDataFile].Values<string_t>());
  }
  std::optional<VectorIterator<int64_t>> first_row_id_entries;
  std::optional<VectorIterator<int64_t>> content_offset_entries;
  std::optional<VectorIterator<int64_t>> content_size_in_bytes_entries;
  if (manifest_format_version >= kIcebergV3) {
    first_row_id_entries.emplace(
      fields[DataFileField::FirstRowId].Values<int64_t>());
    content_offset_entries.emplace(
      fields[DataFileField::ContentOffset].Values<int64_t>());
    content_size_in_bytes_entries.emplace(
      fields[DataFileField::ContentSizeInBytes].Values<int64_t>());
  }

  std::vector<std::pair<uint64_t, std::reference_wrapper<Vector>>>
    partition_vectors;
  if (partition.GetType().id() != LogicalTypeId::SQLNULL) {
    auto& partition_children = StructVector::GetEntries(partition);
    D_ASSERT(partition_children.size() == partition_field_id_to_type.size());
    idx_t child_index = 0;
    partition_vectors.reserve(partition_field_id_to_type.size());
    for (const auto& [field_id, _] : partition_field_id_to_type) {
      auto& values = partition_children[child_index++];
      if (absl::c_any_of(partition_spec.fields, [&](const auto& field) {
            return field.partition_field_id == field_id;
          })) {
        partition_vectors.emplace_back(field_id, values);
      }
    }
  }

  //! Conversion logic
  irs::containers::ReserveMore(result, count);
  for (idx_t i = 0; i < count; i++) {
    IcebergManifestEntry entry;

    entry.status = (IcebergManifestEntryStatusType)ReadRequiredField<int32_t>(
      "status", status_entries[i]);

    auto& data_file = entry.data_file;
    data_file.file_path =
      ReadRequiredField<string_t>("file_path", file_path_entries[i]).AsView();
    data_file.file_format =
      ReadRequiredField<string_t>("file_format", file_format_entries[i])
        .AsView();
    data_file.record_count =
      ReadRequiredField<int64_t>("record_count", record_count_entries[i]);
    data_file.file_size_in_bytes = ReadRequiredField<int64_t>(
      "file_size_in_bytes", file_size_in_bytes_entries[i]);

    data_file.lower_bounds = ReadBounds(lower_bounds_entries[i]);
    data_file.upper_bounds = ReadBounds(upper_bounds_entries[i]);
    data_file.column_sizes =
      ReadCounts("column_sizes", column_sizes_entries[i]);
    data_file.value_counts =
      ReadCounts("value_counts", value_counts_entries[i]);
    data_file.null_value_counts =
      ReadCounts("null_value_counts", null_value_counts_entries[i]);
    data_file.nan_value_counts =
      ReadCounts("nan_value_counts", nan_value_counts_entries[i]);

    data_file.split_offsets =
      ReadList<int64_t>("split_offsets", split_offsets_entries[i]);
    data_file.sort_order_id =
      ReadOptionalField<int32_t>(sort_order_id_entries[i]);

    // The field is required in V1, but its value may still be NULL so the
    // snapshot ID can be inherited. At this point a missing field and a present
    // NULL field are indistinguishable, so do not use ReadRequiredField here.
    entry.SetSnapshotId(ReadOptionalField<int64_t>(snapshot_id_entries[i]));

    //! >= V2
    if (content_entries) {
      data_file.content =
        (IcebergManifestEntryContentType)ReadRequiredField<int32_t>(
          "content", (*content_entries)[i]);
      data_file.equality_ids =
        ReadList<int32_t>("equality_ids", equality_ids_entries[i]);

      entry.SetSequenceNumber(
        ReadOptionalField<int64_t>(sequence_number_entries[i]));
      entry.SetFileSequenceNumber(
        ReadOptionalField<int64_t>(file_sequence_number_entries[i]));

      if (auto val =
            ReadOptionalField<string_t>((*referenced_data_file_entries)[i])) {
        data_file.referenced_data_file = val->GetString();
      }
    } else {
      //! SPEC: Data file field content must default to 0 (data)
      data_file.content = IcebergManifestEntryContentType::DATA;
      //! SPEC: Manifest entry field sequence_number must default to 0
      entry.SetSequenceNumber(0);
      //! SPEC: Manifest entry field file_sequence_number must default to 0
      entry.SetFileSequenceNumber(0);
    }

    //! >= V3
    if (first_row_id_entries) {
      data_file.SetFirstRowId(
        ReadOptionalField<int64_t>((*first_row_id_entries)[i]));
      data_file.content_offset =
        ReadOptionalField<int64_t>((*content_offset_entries)[i]);
      data_file.content_size_in_bytes =
        ReadOptionalField<int64_t>((*content_size_in_bytes_entries)[i]);
    }

    data_file.partition_info.reserve(partition_vectors.size());
    for (const auto& [field_id, values] : partition_vectors) {
      data_file.partition_info.push_back({field_id, values.get().GetValue(i)});
    }
    result.push_back(std::move(entry));
  }
}

}  // namespace duckdb
