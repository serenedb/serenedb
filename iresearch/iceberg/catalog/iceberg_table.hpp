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

#include <cstdint>
#include <iresearch/iceberg/catalog/iceberg_manifests.hpp>
#include <iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp>
#include <iresearch/iceberg/rest_catalog/objects/load_table_result.hpp>
#include <iresearch/iceberg/rest_catalog/objects/load_view_result.hpp>
#include <iresearch/iceberg/rest_catalog/objects/storage_credential.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/tableref/bound_at_clause.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/source.hpp"

namespace sdb::remote {

using IcebergProperties =
  irs::containers::FlatHashMap<std::string, std::string>;

inline constexpr const char* kIcebergComment = "comment";
inline constexpr const char* kIcebergLocation = "location";

struct IcebergTable final : catalog::RemoteOwn {
  const duckdb::IcebergTableSchema& Schema() const {
    return metadata->GetSchemaFromId(schema_id);
  }

  std::shared_ptr<const duckdb::IcebergTableMetadata> metadata;
  std::shared_ptr<const IcebergPending> pending;
  IcebergProperties config;
  std::vector<duckdb::rest_api_objects::StorageCredential> credentials;
  int32_t schema_id = 0;
  bool changed = false;
};

const IcebergTable& TableOf(const catalog::RemoteObject& object) noexcept;
duckdb::virtual_column_map_t IcebergVirtualColumns(int32_t format);

std::shared_ptr<const duckdb::IcebergTableMetadata> ReadMetadata(
  duckdb::ClientContext& context, const std::string& path,
  const std::string& codec);
const std::string* FileAtStart(duckdb::ClientContext& context,
                               const duckdb::IcebergTableMetadata& metadata,
                               std::string_view table);
std::unique_ptr<IcebergTable> ReadTable(
  duckdb::rest_api_objects::LoadTableResult& loaded);
void TakeLogin(IcebergTable& table,
               duckdb::rest_api_objects::LoadTableResult& loaded);
std::unique_ptr<IcebergTable> CopyOf(const IcebergTable& table);
catalog::RemoteObject DescribeTable(catalog::RemotePath path,
                                    std::unique_ptr<IcebergTable> table,
                                    const duckdb::BoundAtClause* at);
catalog::RemoteObject DescribeView(
  catalog::RemotePath path,
  const duckdb::rest_api_objects::LoadViewResult& view,
  std::string_view server);

std::unique_ptr<duckdb::Expression> FillIcebergColumn(
  duckdb::ClientContext& context, const catalog::RemoteObject& object,
  uint32_t column, std::unique_ptr<duckdb::Expression> given);

}  // namespace sdb::remote
