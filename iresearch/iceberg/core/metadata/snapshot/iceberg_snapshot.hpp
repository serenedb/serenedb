////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <string_view>

#include "iresearch/iceberg/core/metadata/schema/iceberg_column_definition.hpp"
#include "iresearch/iceberg/core/metadata/snapshot/iceberg_snapshot_metrics.hpp"
#include "iresearch/iceberg/rest_catalog/objects/snapshot.hpp"

namespace duckdb {

struct IcebergTableMetadata;

enum class IcebergSnapshotOperationType : uint8_t {
  APPEND,
  REPLACE,
  OVERWRITE,
  DELETE,
};

std::string_view IcebergOperationName(IcebergSnapshotOperationType type);

//! An Iceberg snapshot https://iceberg.apache.org/spec/#snapshots
class IcebergSnapshot {
 public:
  IcebergSnapshot(int32_t schema_id) : schema_id(schema_id) {}
  static int64_t NewSnapshotId();
  static IcebergSnapshot ParseSnapshot(
    const rest_api_objects::Snapshot& snapshot, IcebergTableMetadata& metadata);
  rest_api_objects::Snapshot ToRESTObject() const;

 public:
  int32_t GetSchemaId() const;

 private:
  int32_t schema_id;

 public:
  //! Snapshot metadata
  std::optional<int64_t> snapshot_id;
  std::optional<int64_t> parent_snapshot_id;
  std::optional<int64_t> sequence_number;
  std::optional<int64_t> first_row_id;
  std::optional<int64_t> added_rows;
  IcebergSnapshotOperationType operation;
  timestamp_ms_t timestamp_ms;
  std::string manifest_list;
  //! V1 snapshots may embed manifest file paths instead of referencing a
  //! manifest list.
  std::vector<std::string> manifests;
  IcebergSnapshotMetrics metrics;
};

}  // namespace duckdb
