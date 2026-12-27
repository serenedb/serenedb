////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <string>

#include "catalog/oid.hpp"
#include "catalog/source.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/iceberg/catalog/iceberg_manifests.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/core/metadata/schema/iceberg_table_schema.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"
#include "iresearch/iceberg/planning/snapshot/iceberg_snapshot_scan_info.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

struct IcebergScanInfo : public TableFunctionInfo {
 public:
  IcebergScanInfo(std::string location_p,
                  std::shared_ptr<const IcebergTableMetadata> metadata_p,
                  const IcebergOptions& options_p)
    : location(std::move(location_p)),
      owned_metadata(std::move(metadata_p)),
      metadata(*owned_metadata),
      options(options_p),
      snapshot_info(metadata.GetSnapshot(options.snapshot_lookup)),
      schema(metadata.GetSchemaFromId(snapshot_info.schema_id)) {}

 public:
  const std::string location;
  const std::shared_ptr<const IcebergTableMetadata> owned_metadata;
  const IcebergTableMetadata& metadata;
  const IcebergOptions options;
  const IcebergSnapshotScanInfo snapshot_info;
  const IcebergTableSchema& schema;

  std::shared_ptr<const sdb::catalog::RemoteObject> table;
  sdb::catalog::Oid server = 0;
  const sdb::remote::IcebergPending* pending = nullptr;
  irs::containers::FlatHashSet<std::string> only_files;
};

}  // namespace duckdb
