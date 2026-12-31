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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/base/attributes.h>

#include <span>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "server/execution/context.hpp"
#include "server/execution/thread_context.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/copy_function.hpp"
#include "server/remote/iceberg/metadata/record_columns.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"
#include "server/remote/iceberg/metadata/table_schema.hpp"
#include "server/remote/iceberg/planning/snapshot_scan_info.hpp"

namespace duckdb {

struct IcebergManifestFile;

using sequence_number_t = int64_t;

enum class IcebergManifestEntryContentType : uint8_t {
  DATA = 0,
  POSITION_DELETES = 1,
  EQUALITY_DELETES = 2,
};

enum class IcebergManifestEntryStatusType : uint8_t {
  EXISTING = 0,
  ADDED = 1,
  DELETED = 2,
};

//! A partition field of a data file, with the type of its source column
struct IcebergTypedPartitionField {
  const IcebergPartitionSpecField& field;
  LogicalType source_type;
};

struct IcebergPartitionInfo {
  //! The partition field_id
  uint64_t field_id;
  //! The actual partition value for this data file
  Value value;

  bool operator==(const IcebergPartitionInfo& other) const {
    return field_id == other.field_id &&
           Value::NotDistinctFrom(value, other.value);
  }

  template<typename H>
  friend H AbslHashValue(H h, const IcebergPartitionInfo& partition) {
    return H::combine(std::move(h), partition.field_id, partition.value);
  }
};

inline const Value* FindPartitionValue(
  std::span<const IcebergPartitionInfo> partition ABSL_ATTRIBUTE_LIFETIME_BOUND,
  uint64_t field_id) {
  const auto it =
    absl::c_find_if(partition, [&](const IcebergPartitionInfo& info) {
      return info.field_id == field_id;
    });
  return it == partition.end() ? nullptr : &it->value;
}

//! The partition a file belongs to: the per-field values, plus the spec they
//! were produced with. Partition values are only meaningful together with their
//! spec, so the two travel as a pair.
struct IcebergPartition {
  int32_t partition_spec_id = 0;
  std::vector<IcebergPartitionInfo> fields;
};

struct IcebergDataFile {
 public:
  using PartitionColumn = sdb::remote::RecordColumn<
    std::vector<IcebergPartitionInfo> IcebergDataFile::*>;

  static constexpr auto Columns() {
    using File = IcebergDataFile;
    using sdb::remote::RecordColumn;
    return std::tuple{
      RecordColumn{"file_path", 100, &File::file_path, {.required = true}},
      RecordColumn{"file_format", 101, &File::file_format, {.required = true}},
      PartitionColumn{
        "partition", 102, &File::partition_info, {.required = true}},
      RecordColumn{
        "record_count", 103, &File::record_count, {.required = true}},
      RecordColumn{"file_size_in_bytes",
                   104,
                   &File::file_size_in_bytes,
                   {.required = true}},
      RecordColumn{
        "column_sizes", 108, &File::column_sizes, {.nested_ids = {117, 118}}},
      RecordColumn{
        "value_counts", 109, &File::value_counts, {.nested_ids = {119, 120}}},
      RecordColumn{"null_value_counts",
                   110,
                   &File::null_value_counts,
                   {.nested_ids = {121, 122}}},
      RecordColumn{"nan_value_counts",
                   137,
                   &File::nan_value_counts,
                   {.nested_ids = {138, 139}}},
      RecordColumn{
        "lower_bounds", 125, &File::lower_bounds, {.nested_ids = {126, 127}}},
      RecordColumn{
        "upper_bounds", 128, &File::upper_bounds, {.nested_ids = {129, 130}}},
      RecordColumn{
        "split_offsets", 132, &File::split_offsets, {.nested_ids = {133}}},
      RecordColumn{
        "equality_ids", 135, &File::equality_ids, {.nested_ids = {136}}},
      RecordColumn{"sort_order_id", 140, &File::sort_order_id},
      RecordColumn{
        "content", 134, &File::content, {.since = 2, .required = true}},
      RecordColumn{
        "referenced_data_file", 143, &File::referenced_data_file, {.since = 2}},
      RecordColumn{"first_row_id", 142, &File::first_row_id, {.since = 3}},
      RecordColumn{"content_offset", 144, &File::content_offset, {.since = 3}},
      RecordColumn{"content_size_in_bytes",
                   145,
                   &File::content_size_in_bytes,
                   {.since = 3}},
    };
  }

  static std::map<idx_t, LogicalType> GetFieldIdToTypeMapping(
    const IcebergSnapshotScanInfo& snapshot_info,
    const IcebergTableMetadata& metadata,
    const irs::containers::FlatHashSet<int32_t>& partition_spec_ids);
  // The partition fields whose values this data file has. Resolve source types
  // in target_schema, falling back to historical schemas for dropped columns.
  std::vector<IcebergTypedPartitionField> GetPartitionFields(
    const IcebergTableMetadata& metadata,
    const IcebergTableSchema& target_schema) const;

 public:
  void SetFirstRowId(std::optional<int64_t> value) { first_row_id = value; }
  bool HasFirstRowId() const { return !!first_row_id; }
  int64_t GetFirstRowId() const;
  bool IsDeletionVector() const;
  int64_t GetContentSizeInBytes() const;

 public:
  IcebergManifestEntryContentType content =
    IcebergManifestEntryContentType::DATA;
  std::string file_path;
  std::string file_format;
  //! Combined partition information in partition spec order.
  //! Contains name, source_id, field_id, transform, source_type, and the actual
  //! partition value.
  std::vector<IcebergPartitionInfo> partition_info;
  int64_t record_count;

  int64_t file_size_in_bytes;
  irs::TrackedFlatHashMap<int32_t, int64_t> column_sizes;
  irs::TrackedFlatHashMap<int32_t, int64_t> value_counts;
  irs::TrackedFlatHashMap<int32_t, int64_t> null_value_counts;
  irs::TrackedFlatHashMap<int32_t, int64_t> nan_value_counts;
  //! source_id -> blob
  irs::TrackedFlatHashMap<int32_t, Value> lower_bounds;
  irs::TrackedFlatHashMap<int32_t, Value> upper_bounds;
  std::vector<int32_t> equality_ids;
  irs::TrackedVector<int64_t> split_offsets;

  std::optional<int32_t> sort_order_id;

  std::optional<std::string> referenced_data_file;
  std::optional<int64_t> content_offset;
  std::optional<int64_t> content_size_in_bytes;

 private:
  std::optional<int64_t> first_row_id;
};

//! An entry in a manifest file
struct IcebergManifestEntry {
 public:
  static constexpr int32_t kDataFileId = 2;

  static constexpr auto Columns() {
    using Entry = IcebergManifestEntry;
    using sdb::remote::RecordColumn;
    return std::tuple{
      RecordColumn{"status", 0, &Entry::status, {.required = true}},
      RecordColumn{"snapshot_id", 1, &Entry::snapshot_id},
      RecordColumn{"sequence_number", 3, &Entry::sequence_number},
      RecordColumn{"file_sequence_number", 4, &Entry::file_sequence_number},
    };
  }

 public:
  IcebergManifestEntryStatusType status;
  IcebergDataFile data_file;

 public:
  void SetSnapshotId(std::optional<int64_t> value) { snapshot_id = value; }
  //! The explicit snapshot id, or the one inherited from the manifest that
  //! holds this entry
  std::optional<int64_t> GetSnapshotId(
    const IcebergManifestFile& manifest_file) const;
  void SetSequenceNumber(std::optional<sequence_number_t> value) {
    sequence_number = value;
  }
  void SetFileSequenceNumber(std::optional<sequence_number_t> value) {
    file_sequence_number = value;
  }
  sequence_number_t GetSequenceNumber(
    const IcebergManifestFile& manifest_file) const;
  std::optional<sequence_number_t> GetFileSequenceNumber(
    const IcebergManifestFile& manifest_file) const;

 private:
  std::optional<int64_t> snapshot_id;
  std::optional<sequence_number_t> sequence_number;
  std::optional<sequence_number_t> file_sequence_number;
};

//! Manifest entries grouped by partition spec id, so each group can be written
//! into a manifest declaring that spec.
using partitioned_manifest_entry_map_t =
  std::map<int32_t, irs::TrackedVector<IcebergManifestEntry>>;

struct IcebergManifestListEntry;

namespace manifest_file {

std::vector<std::unique_ptr<IcebergColumnDefinition>> Schema(
  int32_t version, std::unique_ptr<IcebergColumnDefinition> partition);

//! Writes the manifest file using the precomputed metadata stored on the list
//! entry.
idx_t WriteToFile(const IcebergTableMetadata& table_metadata,
                  const IcebergManifestListEntry& manifest_entry,
                  ClientContext& context);

}  // namespace manifest_file
}  // namespace duckdb
