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

#include <optional>
#include <string>
#include <vector>

#include "catalog/source.hpp"
#include "iresearch/iceberg/catalog/iceberg_rest.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_file_identity.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iresearch/iceberg/rest_catalog/objects/plan_table_scan_request.hpp"
#include "iresearch/iceberg/rest_catalog/objects/storage_credential.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"

namespace duckdb {

struct IcebergServerSideScanPlan {
  irs::TrackedVector<IcebergManifestListEntry> data_manifests;
  irs::TrackedVector<IcebergManifestListEntry> delete_manifests;
  irs::TrackedNodeHashMap<
    std::string, irs::containers::NodeHashSet<
                   IcebergFileIdentity, absl::Hash<IcebergFileIdentity>,
                   std::equal_to<IcebergFileIdentity>,
                   irs::TrackedAllocator<IcebergFileIdentity>>>
    delete_files_by_data_file;
  std::vector<rest_api_objects::StorageCredential> storage_credentials;
};

std::optional<IcebergServerSideScanPlan> PlanOnServer(
  sdb::catalog::RemoteCall& call, sdb::remote::IcebergRest& rest,
  const sdb::catalog::RemotePath& table, const IcebergTableMetadata& metadata,
  const rest_api_objects::PlanTableScanRequest& request);

}  // namespace duckdb
