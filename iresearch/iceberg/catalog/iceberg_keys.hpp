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

#include <iresearch/iceberg/catalog/iceberg_rest.hpp>
#include <iresearch/iceberg/catalog/iceberg_table.hpp>
#include <iresearch/iceberg/rest_catalog/objects/storage_credential.hpp>
#include <span>
#include <string_view>
#include <vector>

#include "catalog/source.h"

namespace sdb::remote {

bool HoldsFile(const IcebergTable& table, std::string_view file);
std::vector<catalog::RemoteKeys> KeysOf(
  catalog::RemoteCall& call, const IcebergRest& rest,
  const catalog::RemotePath& path, const IcebergTable& table,
  std::span<const duckdb::rest_api_objects::StorageCredential> credentials);

}  // namespace sdb::remote
