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

#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/planning/scan_info.hpp"

namespace duckdb {

struct IcebergDeleteFileReference {
  idx_t manifest_idx;
  idx_t entry_idx;
};

struct IcebergScanPlanContext {
  ClientContext& context;
  FileSystem& fs;
  const std::string& path;
  const IcebergOptions& options;
  const IcebergSnapshotScanInfo& snapshot;
  const IcebergTableMetadata& metadata;
  const IcebergTableSchema& schema;
  const sdb::remote::IcebergPending* pending;
};

}  // namespace duckdb
