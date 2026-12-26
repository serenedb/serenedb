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

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include <cstdint>
#include <iresearch/iceberg/core/metadata/iceberg_file_identity.hpp>
#include <iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp>
#include <iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp>
#include <iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp>
#include <iresearch/iceberg/core/metadata/manifest/iceberg_pending_manifest.hpp>
#include <iresearch/iceberg/core/metadata/snapshot/iceberg_snapshot.hpp>
#include <iresearch/iceberg/core/metadata/snapshot/iceberg_snapshot_metrics.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace sdb::remote {

struct IcebergManifests {
  std::vector<duckdb::IcebergManifestListEntry> entries;
  int64_t next_row_id = 0;
};

struct IcebergRows {
  duckdb::IcebergSnapshotOperationType operation;
  bool replaces_data = false;
  bool replaces_vectors = false;
  int32_t schema_id;
  std::vector<duckdb::IcebergPendingManifest> manifests;
  irs::containers::FlatHashSet<duckdb::IcebergFileIdentity> replaced;
};

struct IcebergPending {
  bool Replaces(const duckdb::IcebergFileIdentity& file) const {
    return absl::c_any_of(rows, [&](const auto& change) {
      return change->replaced.contains(file);
    });
  }
  bool ReplacesData() const noexcept {
    return absl::c_any_of(
      rows, [](const auto& change) { return change->replaces_data; });
  }

  std::shared_ptr<const IcebergManifests> base;
  std::vector<std::shared_ptr<const IcebergRows>> rows;
};

struct IcebergWriter {
  duckdb::ClientContext& context;
  const duckdb::IcebergTableMetadata& metadata;
  std::vector<std::string>& written;
};

int64_t NumberOf(duckdb::ClientContext& context,
                 const duckdb::IcebergTableMetadata& metadata,
                 std::string_view property, int64_t otherwise, int64_t least);

IcebergManifests LoadManifests(duckdb::ClientContext& context,
                               const duckdb::IcebergTableMetadata& metadata);
void LoadEntries(duckdb::ClientContext& context,
                 const duckdb::IcebergTableMetadata& metadata,
                 std::span<duckdb::IcebergManifestListEntry* const> manifests);

void WriteManifest(const IcebergWriter& writer,
                   duckdb::IcebergManifestListEntry& manifest);
std::optional<duckdb::IcebergManifestListEntry> WithoutFiles(
  const IcebergWriter& writer, duckdb::IcebergManifestListEntry& manifest,
  absl::FunctionRef<bool(const duckdb::IcebergFileIdentity&)> replaced,
  duckdb::IcebergSnapshotMetrics& metrics);
void MergeManifests(const IcebergWriter& writer,
                    std::vector<duckdb::IcebergManifestListEntry>& manifests);

}  // namespace sdb::remote
