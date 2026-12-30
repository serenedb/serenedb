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

#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "server/execution/context.hpp"
#include "server/execution/thread_context.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/copy_function.hpp"
#include "server/remote/iceberg/metadata/record_columns.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"
#include "server/remote/iceberg/metadata/table_schema.hpp"
#include "server/remote/iceberg/planning/snapshot_scan_info.hpp"

namespace duckdb {

struct IcebergTable;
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

std::string_view IcebergManifestEntryContentTypeToString(
  IcebergManifestEntryContentType type);
std::string_view IcebergManifestEntryStatusTypeToString(
  IcebergManifestEntryStatusType type);

//! Combined partition information for a single partition field in a data file
struct IcebergExtendedPartitionInfo {
  //! The partition field name
  std::string name;
  //! The source column id from the table schema
  uint64_t source_id = 0;
  //! The partition field id (unique within a partition spec)
  uint64_t field_id = 0;
  //! The partition transform applied to the source column
  IcebergTransform transform;
  //! The source column type from the table schema
  LogicalType source_type;
  //! The actual partition value for this data file
  Value value;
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
  // Get extended partition info. A data_file struct stores partition info as
  // struct {partition_name: val} (with partition field id for the struct key.
  // extended partition info returns extra information about these partitions
  // like source column id, source type, transform, and partition value.
  // Resolve source types in target_schema, falling back to historical schemas
  // for dropped columns.
  const std::vector<IcebergExtendedPartitionInfo> GetExtendedPartitionInfo(
    const IcebergTableMetadata& metadata,
    const IcebergTableSchema& target_schema) const;

 public:
  void SetFirstRowId(std::optional<int64_t> first_row_id);
  bool HasFirstRowId() const;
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
  irs::containers::FlatHashMap<int32_t, int64_t> column_sizes;
  irs::containers::FlatHashMap<int32_t, int64_t> value_counts;
  irs::containers::FlatHashMap<int32_t, int64_t> null_value_counts;
  irs::containers::FlatHashMap<int32_t, int64_t> nan_value_counts;
  //! source_id -> blob
  irs::containers::FlatHashMap<int32_t, Value> lower_bounds;
  irs::containers::FlatHashMap<int32_t, Value> upper_bounds;
  std::vector<int32_t> equality_ids;
  std::vector<int64_t> split_offsets;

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
  void SetSnapshotId(std::optional<int64_t> snapshot_id);
  //! The explicit snapshot id, or the one inherited from the manifest that
  //! holds this entry
  std::optional<int64_t> GetSnapshotId(
    const IcebergManifestFile& manifest_file) const;
  void SetSequenceNumber(std::optional<sequence_number_t> value);
  void SetFileSequenceNumber(std::optional<sequence_number_t> value);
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
  std::map<int32_t, std::vector<IcebergManifestEntry>>;

//! A file's partition values looked up by partition field id.
using partition_value_map_t =
  irs::containers::FlatHashMap<uint64_t, std::reference_wrapper<const Value>>;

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
