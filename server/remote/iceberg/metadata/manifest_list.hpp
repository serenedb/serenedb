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

#include <functional>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/context.hpp"
#include "server/execution/thread_context.hpp"
#include "server/function/copy_function.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/partition_spec.hpp"
#include "server/remote/iceberg/metadata/record_columns.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"

namespace duckdb {

using sequence_number_t = int64_t;

struct FieldSummary {
 public:
  static constexpr auto Columns() {
    using sdb::remote::RecordColumn;
    return std::tuple{
      RecordColumn{
        "contains_null", 509, &FieldSummary::contains_null, {.required = true}},
      RecordColumn{"contains_nan", 518, &FieldSummary::contains_nan},
      RecordColumn{"lower_bound", 510, &FieldSummary::lower_bound},
      RecordColumn{"upper_bound", 511, &FieldSummary::upper_bound},
    };
  }

 public:
  bool contains_null = false;
  std::optional<bool> contains_nan;
  Value lower_bound{LogicalType::BLOB};
  Value upper_bound{LogicalType::BLOB};
};

struct IcebergManifestCounts {
 public:
  static IcebergManifestCounts Zero() { return {0, 0, 0, 0, 0, 0}; }
  void Add(const IcebergManifestEntry& entry);

  bool FilesComplete() const {
    return added_files_count && existing_files_count && deleted_files_count;
  }
  bool RowsComplete() const {
    return added_rows_count && existing_rows_count && deleted_rows_count;
  }
  bool Complete() const { return FilesComplete() && RowsComplete(); }

 public:
  std::optional<uint32_t> added_files_count;
  std::optional<uint32_t> existing_files_count;
  std::optional<uint32_t> deleted_files_count;
  std::optional<idx_t> added_rows_count;
  std::optional<idx_t> existing_rows_count;
  std::optional<idx_t> deleted_rows_count;
};

enum class IcebergManifestContentType : uint8_t {
  DATA = 0,
  DELETE = 1,
};

std::string_view IcebergManifestContentTypeToString(
  IcebergManifestContentType type);

struct IcebergManifestMetadata {
 public:
  IcebergManifestMetadata(int32_t schema_id, int32_t partition_spec_id,
                          int32_t format_version,
                          IcebergManifestContentType content)
    : schema_id(schema_id),
      partition_spec_id(partition_spec_id),
      format_version(format_version),
      content(content) {}

  static IcebergManifestMetadata FromTableMetadata(
    const IcebergTableMetadata& table_metadata,
    IcebergManifestContentType content,
    std::optional<int32_t> partition_spec_id = std::nullopt);

 public:
  int32_t schema_id;
  int32_t partition_spec_id;
  int32_t format_version;
  IcebergManifestContentType content;
};

child_list_t<Value> GetManifestMetadata(
  const IcebergTableMetadata& table_metadata,
  const IcebergManifestMetadata& manifest_metadata);

struct IcebergManifestFile {
 public:
  static constexpr auto Columns() {
    using File = IcebergManifestFile;
    using sdb::remote::RecordColumn;
    constexpr sdb::remote::ColumnRules kCount{.written_non_null = true};
    constexpr sdb::remote::ColumnRules kSinceV2{
      .since = 2, .required = true, .zero_if_missing = true};
    return std::tuple{
      RecordColumn{
        "manifest_path", 500, &File::manifest_path, {.required = true}},
      RecordColumn{
        "manifest_length", 501, &File::manifest_length, {.required = true}},
      RecordColumn{
        "partition_spec_id", 502, &File::partition_spec_id, {.required = true}},
      RecordColumn{
        "added_snapshot_id", 503, &File::added_snapshot_id, {.required = true}},
      RecordColumn{
        "added_files_count", 504,
        [](auto& file) -> auto& { return file.counts.added_files_count; },
        kCount},
      RecordColumn{
        "existing_files_count", 505,
        [](auto& file) -> auto& { return file.counts.existing_files_count; },
        kCount},
      RecordColumn{
        "deleted_files_count", 506,
        [](auto& file) -> auto& { return file.counts.deleted_files_count; },
        kCount},
      RecordColumn{
        "added_rows_count", 512,
        [](auto& file) -> auto& { return file.counts.added_rows_count; },
        kCount},
      RecordColumn{
        "existing_rows_count", 513,
        [](auto& file) -> auto& { return file.counts.existing_rows_count; },
        kCount},
      RecordColumn{
        "deleted_rows_count", 514,
        [](auto& file) -> auto& { return file.counts.deleted_rows_count; },
        kCount},
      RecordColumn{"partitions", 507, &File::partitions, {.nested_ids = {508}}},
      RecordColumn{"content", 517, &File::content, kSinceV2},
      RecordColumn{"sequence_number", 515, &File::sequence_number, kSinceV2},
      RecordColumn{"min_sequence_number", 516, &File::min_sequence_number,
                   kSinceV2},
      RecordColumn{"first_row_id", 520, &File::first_row_id, {.since = 3}},
    };
  }

 public:
  //! Path to the manifest AVRO file
  std::string manifest_path;
  //! Length of the manifest file in bytes
  int64_t manifest_length = 0;
  //! The id of the partition spec referenced by this manifest (and the data
  //! files that are part of it)
  int32_t partition_spec_id = 0;
  //! either data or deletes
  IcebergManifestContentType content = IcebergManifestContentType::DATA;
  std::optional<sequence_number_t> first_row_id;
  //! sequence_number when manifest was added to table (0 for Iceberg v1)
  std::optional<sequence_number_t> sequence_number;
  std::optional<sequence_number_t> min_sequence_number;
  std::optional<int64_t> added_snapshot_id;
  //! The count fields were optional in V1 manifest lists. A missing count means
  //! unknown/non-zero, not zero.
  IcebergManifestCounts counts;
  //! The field summaries of the partition (if present)
  std::vector<FieldSummary> partitions;

 public:
  const IcebergPartitionSpec& GetPartitionSpec(
    const IcebergTableMetadata& metadata) const {
    const auto* spec = irs::FindIn(metadata.partition_specs, partition_spec_id);
    if (!spec) [[unlikely]] {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Manifest ", manifest_path, " references 'partition_spec_id' ",
                partition_spec_id, " which doesn't exist"));
    }
    return *spec;
  }
  void CheckPartitions(const IcebergPartitionSpec& partition_spec) const;
  void SetCountsFromEntries(std::span<const IcebergManifestEntry> entries);
  void SetPartitionsFromEntries(const IcebergTableMetadata& metadata,
                                const IcebergTableSchema& target_schema,
                                const IcebergPartitionSpec& partition_spec,
                                std::span<const IcebergManifestEntry> entries);
};

struct IcebergFileMetrics {
 public:
  void Add(const IcebergDataFile& file);

 public:
  int64_t files_size = 0;
  int64_t data_files = 0;
  int64_t records = 0;
  int64_t delete_files = 0;
  int64_t position_delete_files = 0;
  int64_t deletion_vectors = 0;
  int64_t position_deletes = 0;
  int64_t equality_delete_files = 0;
  int64_t equality_deletes = 0;
};

//! Snapshot metrics gathered for a manifest
struct IcebergManifestMetrics {
  IcebergFileMetrics added;
  IcebergFileMetrics removed;
};

struct IcebergManifestListEntry {
 public:
  using Entries = std::vector<IcebergManifestEntry>;
  using EntryStorage = std::variant<std::monostate, Entries,
                                    std::reference_wrapper<const Entries>>;

  IcebergManifestListEntry() = default;
  IcebergManifestListEntry(IcebergManifestFile file) : file(std::move(file)) {}
  IcebergManifestListEntry(IcebergManifestFile file,
                           IcebergManifestMetadata manifest_metadata)
    : file(std::move(file)), manifest_metadata(manifest_metadata) {}

 public:
  static IcebergManifestListEntry CreateFromEntries(
    FileSystem& fs, sequence_number_t sequence_number,
    const IcebergTableMetadata& table_metadata,
    const IcebergManifestMetadata& manifest_metadata,
    EntryStorage&& manifest_entries, int64_t& next_row_id);
  bool HasManifestEntries() const {
    return !std::holds_alternative<std::monostate>(manifest_entries);
  }
  const Entries& GetManifestEntries() const {
    D_ASSERT(HasManifestEntries());
    if (const auto* entries = std::get_if<Entries>(&manifest_entries)) {
      return *entries;
    }
    return std::get<std::reference_wrapper<const Entries>>(manifest_entries);
  }
  Entries& GetOrCreateManifestEntries() {
    if (auto* entries = std::get_if<Entries>(&manifest_entries)) {
      return *entries;
    }
    if (HasManifestEntries()) {
      return manifest_entries.emplace<Entries>(GetManifestEntries());
    }
    return manifest_entries.emplace<Entries>();
  }

 public:
  IcebergManifestFile file;
  std::optional<IcebergManifestMetadata> manifest_metadata;
  EntryStorage manifest_entries;
  //! Metrics gathered during 'CreateFromEntries'
  std::optional<IcebergManifestMetrics> metrics;
};

struct IcebergManifestList {
 public:
  IcebergManifestList(int64_t snapshot_id, sequence_number_t sequence_number,
                      const std::string& path)
    : path(path), snapshot_id(snapshot_id), sequence_number(sequence_number) {}

 public:
  const std::vector<IcebergManifestListEntry>& GetManifestFilesConst() const {
    return manifest_entries;
  }
  const std::string& GetPath() const { return path; }
  sequence_number_t GetSequenceNumber() const { return sequence_number; }

  void AddNewManifestFile(IcebergManifestListEntry&& manifest_list_entry) {
    auto& manifest_file = manifest_list_entry.file;
    manifest_file.sequence_number = sequence_number;
    manifest_file.added_snapshot_id = snapshot_id;

    if (!manifest_file.min_sequence_number ||
        *manifest_file.min_sequence_number > sequence_number) {
      manifest_file.min_sequence_number = sequence_number;
    }
    manifest_entries.push_back(std::move(manifest_list_entry));
  }
  void AddExistingManifestFile(IcebergManifestListEntry&& manifest_file) {
    manifest_entries.push_back(std::move(manifest_file));
  }

  std::vector<IcebergManifestListEntry> GetManifestListEntries() {
    return std::move(manifest_entries);
  }

 public:
  static void LoadManifestFiles(std::string_view iceberg_path,
                                const IcebergTableMetadata& metadata,
                                const IcebergSnapshotScanInfo& snapshot_info,
                                ClientContext& context,
                                const IcebergOptions& options,
                                std::vector<IcebergManifestListEntry>& result);
  static std::unique_ptr<IcebergManifestList> Load(
    const std::string& iceberg_path, const IcebergTableMetadata& metadata,
    const IcebergSnapshotScanInfo& snapshot_info, ClientContext& context,
    const IcebergOptions& options);

 private:
  std::string path;
  int64_t snapshot_id;
  sequence_number_t sequence_number;
  std::vector<IcebergManifestListEntry> manifest_entries;
};

namespace manifest_list {

void WriteToFile(const IcebergTableMetadata& table_metadata,
                 const IcebergManifestList& manifest_list,
                 ClientContext& context);

}  // namespace manifest_list
}  // namespace duckdb
