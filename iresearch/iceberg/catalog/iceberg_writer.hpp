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
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/iceberg/catalog/iceberg_session.hpp>
#include <iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp>
#include <iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp>
#include <iresearch/main/client_context.hpp>
#include <memory>
#include <string_view>
#include <vector>

#include "catalog/source.hpp"

namespace sdb::remote {

void RequireWritableFormat(const duckdb::IcebergTableMetadata& metadata,
                           std::string_view verb);
void CheckWrite(const catalog::RemoteObject& table,
                const catalog::WriteRequest& request);
uint64_t AddWrittenFiles(duckdb::ClientContext& context,
                         const duckdb::IcebergTableMetadata& metadata,
                         std::string_view table, duckdb::DataChunk& written,
                         std::vector<duckdb::IcebergManifestEntry>& files);
std::unique_ptr<catalog::RemoteSink> WriteIceberg(
  duckdb::ClientContext& context, IcebergSession& session,
  const catalog::RemoteObject& table, const catalog::WriteRequest& request);

}  // namespace sdb::remote
