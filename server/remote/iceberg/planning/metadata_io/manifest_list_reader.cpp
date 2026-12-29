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

#include "server/remote/iceberg/planning/metadata_io/manifest_list_reader.hpp"

#include <optional>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/remote/iceberg/metadata/avro_fields.hpp"
#include "server/remote/iceberg/planning/metadata_io/read_field.hpp"

namespace duckdb {
namespace {

template<typename T>
std::optional<idx_t> ReadOptionalCount(
  const char* name, const typename VectorIterator<T>::ValueEntry& entry) {
  if (!entry.IsValid()) {
    return std::nullopt;
  }
  auto value = entry.GetValueUnsafe();
  if (value < 0) {
    throw InvalidConfigurationException(
      "manifest_file field '%s' cannot be negative", name);
  }
  return NumericCast<idx_t>(value);
}

}  // namespace

void ReadManifestListChunk(DataChunk& chunk, int32_t table_format_version,
                           std::vector<IcebergManifestListEntry>& result) {
  const auto count = chunk.size();

  //! Setup logic

  //! NOTE: The manifest list has no format-version metadata, so
  //! table_format_version is used only to traverse the columns. Fields that may
  //! originate from a V1 list are decoded using their backward-compatible
  //! defaults below.
  const auto manifest_path_entries =
    chunk.data[ManifestListColumn::ManifestPath].Values<string_t>();
  const auto manifest_length_entries =
    chunk.data[ManifestListColumn::ManifestLength].Values<int64_t>();
  const auto partition_spec_id_entries =
    chunk.data[ManifestListColumn::PartitionSpecId].Values<int32_t>();
  const auto added_snapshot_id_entries =
    chunk.data[ManifestListColumn::AddedSnapshotId].Values<int64_t>();
  const auto added_files_count_entries =
    chunk.data[ManifestListColumn::AddedFilesCount].Values<int32_t>();
  const auto existing_files_count_entries =
    chunk.data[ManifestListColumn::ExistingFilesCount].Values<int32_t>();
  const auto deleted_files_count_entries =
    chunk.data[ManifestListColumn::DeletedFilesCount].Values<int32_t>();
  const auto added_rows_count_entries =
    chunk.data[ManifestListColumn::AddedRowsCount].Values<int64_t>();
  const auto existing_rows_count_entries =
    chunk.data[ManifestListColumn::ExistingRowsCount].Values<int64_t>();
  const auto deleted_rows_count_entries =
    chunk.data[ManifestListColumn::DeletedRowsCount].Values<int64_t>();
  const auto partitions_entries =
    chunk.data[ManifestListColumn::Partitions]
      .Values<
        VectorListType<VectorStructType<bool, bool, string_t, string_t>>>();

  std::optional<VectorIterator<int32_t>> content_entries;
  std::optional<VectorIterator<int64_t>> sequence_number_entries;
  std::optional<VectorIterator<int64_t>> min_sequence_number_entries;
  if (table_format_version >= kIcebergV2) {
    content_entries.emplace(
      chunk.data[ManifestListColumn::Content].Values<int32_t>());
    sequence_number_entries.emplace(
      chunk.data[ManifestListColumn::SequenceNumber].Values<int64_t>());
    min_sequence_number_entries.emplace(
      chunk.data[ManifestListColumn::MinSequenceNumber].Values<int64_t>());
  }
  std::optional<VectorIterator<int64_t>> first_row_id_entries;
  if (table_format_version >= kIcebergV3) {
    first_row_id_entries.emplace(
      chunk.data[ManifestListColumn::FirstRowId].Values<int64_t>());
  }

  //! Conversion logic
  irs::containers::ReserveMore(result, count);
  for (idx_t i = 0; i < count; i++) {
    IcebergManifestFile manifest(
      ReadRequiredField<string_t>("manifest_path", manifest_path_entries[i])
        .GetString());
    manifest.manifest_length =
      ReadRequiredField<int64_t>("manifest_length", manifest_length_entries[i]);
    manifest.added_snapshot_id = ReadRequiredField<int64_t>(
      "added_snapshot_id", added_snapshot_id_entries[i]);
    manifest.partition_spec_id = ReadRequiredField<int32_t>(
      "partition_spec_id", partition_spec_id_entries[i]);
    IcebergManifestCounts manifest_counts;
    manifest_counts.added_files_count = ReadOptionalCount<int32_t>(
      "added_files_count", added_files_count_entries[i]);
    manifest_counts.existing_files_count = ReadOptionalCount<int32_t>(
      "existing_files_count", existing_files_count_entries[i]);
    manifest_counts.deleted_files_count = ReadOptionalCount<int32_t>(
      "deleted_files_count", deleted_files_count_entries[i]);
    manifest_counts.added_rows_count = ReadOptionalCount<int64_t>(
      "added_rows_count", added_rows_count_entries[i]);
    manifest_counts.existing_rows_count = ReadOptionalCount<int64_t>(
      "existing_rows_count", existing_rows_count_entries[i]);
    manifest_counts.deleted_rows_count = ReadOptionalCount<int64_t>(
      "deleted_rows_count", deleted_rows_count_entries[i]);
    if (manifest_counts.added_files_count ||
        manifest_counts.existing_files_count ||
        manifest_counts.deleted_files_count ||
        manifest_counts.added_rows_count ||
        manifest_counts.existing_rows_count ||
        manifest_counts.deleted_rows_count) {
      manifest.counts = std::move(manifest_counts);
    }

    if (content_entries) {
      manifest.content = IcebergManifestContentType(
        ReadRequiredField<int32_t>("content", (*content_entries)[i]));
      manifest.sequence_number = ReadRequiredField<int64_t>(
        "sequence_number", (*sequence_number_entries)[i]);
      manifest.min_sequence_number = ReadRequiredField<int64_t>(
        "min_sequence_number", (*min_sequence_number_entries)[i]);
    } else {
      //! SPEC: Manifest list field sequence-number must default to 0
      manifest.sequence_number = 0;
      //! SPEC: Manifest list field min-sequence-number must default to 0
      manifest.min_sequence_number = 0;
      //! SPEC: Manifest list field content must default to 0 (data)
      manifest.content = IcebergManifestContentType::DATA;
    }

    if (first_row_id_entries) {
      manifest.first_row_id =
        ReadOptionalField<int64_t>((*first_row_id_entries)[i]);
    }

    auto partition_entry = partitions_entries[i];
    if (partition_entry.IsValid()) {
      manifest.partitions.has_partitions = true;
      auto& summaries = manifest.partitions.field_summary;
      summaries.reserve(partition_entry.GetListLength());
      for (const auto summary_entry : partition_entry.GetChildValues()) {
        FieldSummary summary;
        auto contains_null_entry = summary_entry.template GetChildValue<0>();
        summary.contains_null =
          ReadRequiredField<bool>("contains_null", contains_null_entry);
        auto contains_nan_entry = summary_entry.template GetChildValue<1>();
        summary.contains_nan = ReadOptionalField<bool>(contains_nan_entry);
        summary.lower_bound =
          ReadBlobField(summary_entry.template GetChildValue<2>());
        summary.upper_bound =
          ReadBlobField(summary_entry.template GetChildValue<3>());
        summaries.push_back(std::move(summary));
      }
    }
    result.push_back(std::move(manifest));
  }
}

}  // namespace duckdb
