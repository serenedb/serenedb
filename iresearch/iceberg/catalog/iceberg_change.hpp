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

#include <cstddef>
#include <cstdint>
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/common/optional_idx.hpp>
#include <iresearch/iceberg/catalog/iceberg_manifests.hpp>
#include <iresearch/iceberg/catalog/iceberg_table.hpp>
#include <iresearch/iceberg/core/deletes/iceberg_delete_data.hpp>
#include <iresearch/iceberg/core/metadata/iceberg_file_identity.hpp>
#include <iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp>
#include <iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp>
#include <iresearch/iceberg/core/metadata/manifest/iceberg_pending_manifest.hpp>
#include <iresearch/iceberg/core/metadata/partition/iceberg_partition_spec.hpp>
#include <iresearch/iceberg/core/metadata/schema/iceberg_table_schema.hpp>
#include <iresearch/iceberg/core/metadata/snapshot/iceberg_snapshot.hpp>
#include <iresearch/iceberg/core/metadata/sort/iceberg_sort_order.hpp>
#include <iresearch/iceberg/rest_catalog/objects/table_requirement.hpp>
#include <iresearch/iceberg/rest_catalog/objects/table_update.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "catalog/source.h"

namespace sdb::remote {

struct IcebergFiles {
  std::vector<duckdb::IcebergManifestEntry> data;
  duckdb::partitioned_manifest_entry_map_t deletes;
  std::vector<duckdb::IcebergFileIdentity> replaced;
};

struct IcebergVector {
  duckdb::IcebergFileIdentity file;
  duckdb::IcebergRowSet rows;
};

class IcebergChange final {
 public:
  using Update = duckdb::rest_api_objects::TableUpdate;
  using Requirement = duckdb::rest_api_objects::TableRequirement;

  struct Snapshot {
    duckdb::IcebergSnapshotOperationType operation;
    int32_t schema_id;
    std::vector<duckdb::IcebergPendingManifest> manifests;
    bool replaces_data = false;
    bool replaces_vectors = false;
  };
  using Step = std::variant<Update, Snapshot>;

  IcebergChange(catalog::RemotePath path, std::unique_ptr<IcebergTable> table);

  const catalog::RemotePath& Path() const noexcept { return _path; }
  const IcebergTable& Table() const noexcept { return *_table; }
  const duckdb::IcebergTableMetadata& Metadata() const noexcept {
    return *_table->metadata;
  }
  std::unique_ptr<IcebergTable> Described();

  bool IsStaged() const noexcept { return _staged; }
  bool Deletes() const noexcept;
  bool CanRepeat() const noexcept;
  std::span<const Step> Steps() const noexcept { return _steps; }
  size_t Snapshots() const noexcept { return _snapshots; }
  std::vector<Requirement> Requirements() const;

  void Create(bool staged, bool repeats_metadata);
  void SetSchema(std::shared_ptr<duckdb::IcebergTableSchema> schema,
                 duckdb::optional_idx last_column);
  void SetPartition(duckdb::IcebergPartitionSpec spec);
  void SetSort(duckdb::IcebergSortOrder order);
  void SetFormat(int32_t version);
  void SetProperties(duckdb::case_insensitive_map_t<std::string> properties);
  void RemoveProperties(std::vector<std::string> names);
  void RollBackTo(int64_t snapshot);
  void AddRows(duckdb::ClientContext& context,
               duckdb::IcebergSnapshotOperationType operation,
               IcebergFiles files);

  IcebergManifests& Base() noexcept { return _base; }
  const IcebergManifests& Base() const noexcept { return _base; }
  std::optional<int64_t> Scanned() const noexcept { return _scanned; }
  bool IsReplaced(const duckdb::IcebergFileIdentity& file,
                  size_t snapshots) const {
    const auto it = _replaced.find(file);
    return it != _replaced.end() && it->second < snapshots;
  }
  bool IsReplacedBy(const duckdb::IcebergFileIdentity& file,
                    size_t snapshot) const {
    const auto it = _replaced.find(file);
    return it != _replaced.end() && it->second == snapshot;
  }
  irs::containers::NodeHashMap<std::string, IcebergVector>& Vectors() noexcept {
    return _vectors;
  }

  void Reload(duckdb::ClientContext& context,
              std::unique_ptr<IcebergTable> table);

 private:
  struct Identity {
    explicit Identity(const duckdb::IcebergTableMetadata& metadata);

    bool operator==(const Identity&) const = default;

    std::string uuid;
    int32_t schema;
    int32_t partition;
    std::optional<uint64_t> sort;
  };

  template<typename Edit>
  void Change(Edit&& edit);
  template<typename T>
  T& Add(std::optional<T> Update::*kind, std::string_view action);

  const catalog::RemotePath _path;
  std::unique_ptr<IcebergTable> _table;
  const Identity _identity;
  std::optional<int64_t> _main;
  std::optional<int64_t> _scanned;
  std::optional<int32_t> _last_partition;
  std::vector<Step> _steps;
  size_t _snapshots = 0;
  IcebergManifests _base;
  irs::containers::NodeHashMap<duckdb::IcebergFileIdentity, size_t> _replaced;
  irs::containers::NodeHashMap<std::string, IcebergVector> _vectors;
  bool _staged = false;
  bool _keeps_schema = false;
  bool _moves_main = false;
};

duckdb::rest_api_objects::TableUpdate PointMainTo(int64_t snapshot);

}  // namespace sdb::remote
