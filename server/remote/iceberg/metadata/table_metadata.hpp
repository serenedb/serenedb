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

#include <absl/container/btree_map.h>
#include <absl/functional/function_ref.h>

#include <span>
#include <string_view>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/metadata/column_definition.hpp"
#include "server/remote/iceberg/metadata/field_mapping.hpp"
#include "server/remote/iceberg/metadata/partition_spec.hpp"
#include "server/remote/iceberg/metadata/snapshot.hpp"
#include "server/remote/iceberg/metadata/sort_order.hpp"
#include "server/remote/iceberg/metadata/table_schema.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/planning/snapshot_scan_info.hpp"
#include "server/remote/iceberg/rest/list.hpp"

namespace duckdb {

// common Iceberg table property keys
inline constexpr std::string_view WRITE_UPDATE_MODE = "write.update.mode";
inline constexpr std::string_view WRITE_DELETE_MODE = "write.delete.mode";
inline constexpr std::string_view WRITE_MERGE_MODE = "write.merge.mode";
inline constexpr std::string_view WRITE_DELETE_ISOLATION_LEVEL =
  "write.delete.isolation-level";

struct IcebergMetadataLogItem {
 public:
  IcebergMetadataLogItem(const std::string& path, timestamp_ms_t timestamp_ms)
    : metadata_file(path), timestamp_ms(timestamp_ms) {}

 public:
  std::string metadata_file;
  timestamp_ms_t timestamp_ms;
};

struct IcebergTableMetadataSchemas {
 public:
  IcebergTableMetadataSchemas() = default;
  explicit IcebergTableMetadataSchemas(
    absl::btree_map<int32_t, std::shared_ptr<IcebergTableSchema>> schemas_p)
    : schemas(std::move(schemas_p)) {
    for (auto& [_, schema] : schemas) {
      if (!schema) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG(
            "Can't create IcebergTableMetadataSchemas from NULL schema(s)"));
      }
    }
  }

 public:
  //! The newest schema with the field
  optional_ptr<const IcebergTableSchema> FindSchemaWithFieldId(
    int32_t field_id) const;
  optional_ptr<const IcebergColumnDefinition> FindColumnByFieldId(
    int32_t field_id) const;
  const IcebergTableSchema& GetSchemaFromId(int32_t schema_id) const;
  void ForEachSchema(
    absl::FunctionRef<void(const IcebergTableSchema&)> callback) const;
  bool IsEmpty() const { return schemas.empty(); }
  IcebergTableSchema& AddSchemaOrGetExisting(
    std::shared_ptr<IcebergTableSchema> schema);

 private:
  //! schema_id -> schema
  absl::btree_map<int32_t, std::shared_ptr<IcebergTableSchema>> schemas;
};

//! A structure to store "LoadTableResult" information that changes as a
//! transaction goes on Everything is parsed from a load table result, but if a
//! transaction changes a schema, those schema updates are reflected here and
//! never within the catalog that lives beyond transactions
struct IcebergTableMetadata {
 public:
  IcebergTableMetadata(const IcebergTableMetadata&) = delete;
  IcebergTableMetadata& operator=(const IcebergTableMetadata&) = delete;
  IcebergTableMetadata(IcebergTableMetadata&&) = default;
  IcebergTableMetadata& operator=(IcebergTableMetadata&&) = default;

 public:
  static rest_api_objects::TableMetadata Parse(
    const std::string& path, FileSystem& fs,
    const std::string& metadata_compression_codec);
  static IcebergTableMetadata FromTableMetadata(
    const rest_api_objects::TableMetadata& table_metadata);
  IcebergTableMetadata Copy() const;
  static std::string GetMetaDataPath(ClientContext& context,
                                     const std::string& path, FileSystem& fs,
                                     const IcebergOptions& options);
  optional_ptr<const IcebergSnapshot> GetLatestSnapshot() const;
  const IcebergTableSchema& GetLatestSchema() const {
    return GetSchemaFromId(current_schema_id);
  }
  const IcebergPartitionSpec& GetLatestPartitionSpec() const;
  const irs::containers::FlatHashMap<int32_t, IcebergPartitionSpec>&
  GetPartitionSpecs() const {
    return partition_specs;
  }

  bool HasSortOrder() const { return default_sort_order_id.IsValid(); }
  const IcebergSortOrder& GetLatestSortOrder() const;

  optional_ptr<const IcebergSnapshot> GetSnapshotById(
    int64_t snapshot_id) const;
  optional_ptr<const IcebergSnapshot> GetSnapshotByTimestampMS(
    timestamp_ms_t timestamp) const;

  //! Version extraction and identification
  static std::string GetTableVersionFromHint(const std::string& path,
                                             FileSystem& fs,
                                             const std::string& version_format);
  static std::string GuessTableVersion(const std::string& meta_path,
                                       FileSystem& fs,
                                       const IcebergOptions& options);
  static std::string PickTableVersion(
    FileSystem& fs, std::span<const OpenFileInfo> found_metadata,
    std::string_view glob);

  //! Internal JSON parsing functions
  optional_ptr<const IcebergSnapshot> FindSnapshotByIdInternal(
    int64_t target_id) const;
  const IcebergTableSchema& GetSchemaFromId(int32_t schema_id) const {
    return schemas.GetSchemaFromId(schema_id);
  }
  //! Searches every schema (current and historical) for a column with the given
  //! field-id. Used to resolve equality-delete columns that have since been
  //! dropped from the table.
  optional_ptr<const IcebergColumnDefinition> FindColumnByFieldId(
    int32_t field_id) const {
    return schemas.FindColumnByFieldId(field_id);
  }
  optional_ptr<const IcebergPartitionSpec> FindPartitionSpecById(
    int32_t spec_id) const;
  optional_ptr<const IcebergSortOrder> FindSortOrderById(int32_t sort_id) const;
  IcebergSnapshotScanInfo GetSnapshot(
    const IcebergSnapshotLookup& lookup) const;

  const std::string& GetLocation() const { return location; }
  const std::string GetDataPath(FileSystem& fs) const;
  const std::string GetMetadataPath(FileSystem& fs) const;

  bool HasLastPartitionId() const { return last_partition_field_id.IsValid(); }
  int32_t GetLastPartitionFieldId() const;

  std::string_view GetTableProperty(std::string_view name) const;
  //! Whether the given write mode property (write.delete.mode,
  //! write.update.mode or write.merge.mode) allows writing merge-on-read delete
  //! files
  bool AllowsMergeOnRead(std::string_view write_mode_property) const;
  std::string ToJSON() const;
  void WriteMetadata(ClientContext& context, const std::string& path) const;
  bool WriteVersionHint(ClientContext& context, const std::string& path,
                        const std::string& metadata_json_path) const;

 public:
  void SetCurrentSchemaId(int32_t value) { current_schema_id = value; }
  int32_t GetCurrentSchemaId() const { return current_schema_id; }

  const IcebergTableMetadataSchemas& GetSchemas() const { return schemas; }
  IcebergTableMetadataSchemas& GetSchemasMutable() { return schemas; }

 private:
  JSONMutableValue SchemasToJSON(JSONWriter& writer) const;
  JSONMutableValue PartitionsToJSON(JSONWriter& writer) const;
  JSONMutableValue TablePropertiesToJSON(JSONWriter& writer) const;
  JSONMutableValue SnapshotsToJSON(JSONWriter& writer) const;
  JSONMutableValue SnapshotLogToJSON(JSONWriter& writer) const;
  JSONMutableValue SortOrdersToJSON(JSONWriter& writer) const;

 public:
  std::string table_uuid;
  std::string location;

  int32_t iceberg_version = 1;
  int32_t default_spec_id = 0;
  std::optional<int64_t> next_row_id;
  optional_idx default_sort_order_id;

  std::optional<int64_t> current_snapshot_id;
  int64_t last_sequence_number = 0;
  timestamp_ms_t last_updated_ms{0};

  optional_idx last_column_id;
  optional_idx last_partition_field_id;

  //! partition_spec_id -> partition spec
  irs::containers::FlatHashMap<int32_t, IcebergPartitionSpec> partition_specs;
  //! sort_order_id -> sort spec
  irs::containers::FlatHashMap<int32_t, IcebergSortOrder> sort_specs;
  //! snapshot_id -> snapshot
  irs::containers::NodeHashMap<int64_t, IcebergSnapshot> snapshots;
  //! History of refs.main per Iceberg spec "snapshot-log": (snapshot_id, raw
  //! millis) pairs recording each change to current-snapshot-id, sorted
  //! ascending by ms. Used for spec-compliant point-in-time resolution;
  //! side-branch commits are absent. Stored as raw millis (matching the REST
  //! API representation and last_updated_ms) to keep all timestamp comparisons
  //! in a single unit.
  std::vector<std::pair<int64_t /*snapshot_id*/, timestamp_ms_t>> snapshot_log;
  std::vector<IcebergFieldMapping> mappings;

  //! table properties
  irs::containers::FlatHashMap<std::string, std::string> table_properties;

  std::vector<IcebergMetadataLogItem> metadata_log;

 public:
  explicit IcebergTableMetadata(IcebergTableMetadataSchemas schemas)
    : schemas(std::move(schemas)) {}

 private:
  int32_t current_schema_id = 0;
  IcebergTableMetadataSchemas schemas;
};

}  // namespace duckdb
