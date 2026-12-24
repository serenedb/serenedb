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
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/iceberg/catalog/iceberg_settings.hpp>
#include <iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp>
#include <iresearch/iceberg/rest_catalog/objects/load_table_result.hpp>
#include <iresearch/iceberg/rest_catalog/objects/load_view_result.hpp>
#include <iresearch/iceberg/rest_catalog/objects/storage_credential.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/tableref/bound_at_clause.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/source.h"

namespace sdb::remote {

class IcebergChange;

struct IcebergTable final : catalog::RemoteOwn {
  const duckdb::IcebergTableSchema& Schema() const {
    return metadata->GetSchemaFromId(schema_id);
  }

  std::shared_ptr<const duckdb::IcebergTableMetadata> metadata;
  duckdb::case_insensitive_map_t<std::string> config;
  std::vector<duckdb::rest_api_objects::StorageCredential> credentials;
  IcebergChange* change = nullptr;
  int32_t schema_id = 0;
  bool renamed = false;
};

struct IcebergView final : catalog::RemoteOwn {
  std::string refused;
};

const IcebergTable& TableOf(const catalog::RemoteObject& object) noexcept;

std::shared_ptr<const duckdb::IcebergTableMetadata> ReadMetadata(
  duckdb::ClientContext& context, const std::string& path,
  const std::string& codec);
std::unique_ptr<IcebergTable> ReadTable(
  catalog::RemoteCall& call, const IcebergSettings& settings,
  duckdb::rest_api_objects::LoadTableResult loaded);
std::unique_ptr<IcebergTable> CopyOf(const IcebergTable& table);
std::shared_ptr<const duckdb::IcebergTableMetadata> MetadataAtStart(
  duckdb::ClientContext& context, const IcebergTable& table,
  std::string_view name);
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
