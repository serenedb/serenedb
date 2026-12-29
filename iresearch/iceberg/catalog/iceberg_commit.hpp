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

#include <absl/functional/function_ref.h>

#include <iresearch/iceberg/catalog/iceberg_change.hpp>
#include <iresearch/iceberg/catalog/iceberg_rest.hpp>
#include <iresearch/iceberg/catalog/iceberg_table.hpp>
#include <iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp>
#include <iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/utils/tracked.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/source.hpp"

namespace sdb::remote {

bool CommitsMany(const IcebergRest& rest);
IcebergOutcome CommitTables(
  catalog::RemoteCall& call, IcebergRest& rest,
  std::span<IcebergChange* const> changes,
  absl::FunctionRef<std::unique_ptr<IcebergTable>(const catalog::RemotePath&)>
    load);
void WriteFirstSnapshot(
  duckdb::ClientContext& context,
  const std::shared_ptr<duckdb::IcebergTableMetadata>& metadata,
  irs::TrackedVector<duckdb::IcebergManifestEntry> files,
  irs::TrackedVector<std::string>& written);

void RemoveFiles(
  duckdb::ClientContext& context, std::string_view what,
  absl::FunctionRef<void(irs::TrackedVector<std::string>&)> collect) noexcept;
void RemoveFilesOf(duckdb::ClientContext& context,
                   const IcebergChange& change) noexcept;

}  // namespace sdb::remote
