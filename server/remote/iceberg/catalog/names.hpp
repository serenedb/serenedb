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
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/relation.hpp"
#include "server/function/table_function.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/planning/scan_info.hpp"
#include "server/remote/source.hpp"

namespace sdb::remote {

inline constexpr std::string_view kIceberg = "iceberg";
inline constexpr std::string_view kIcebergScan = "iceberg_scan";

struct IcebergSchemaName {
  catalog::Oid server = 0;
  std::string schema;
};

const std::string& NameIn(const duckdb::TableFunctionBindInput& call);
catalog::RemoteRelation NamedIceberg(duckdb::TableFunctionBindInput& call,
                                     catalog::RemoteKind kind);
IcebergSchemaName NamedIcebergSchema(duckdb::TableFunctionBindInput& call);

std::shared_ptr<duckdb::IcebergScanInfo> ScanInfoOf(
  const catalog::RemoteRelation& relation,
  const duckdb::IcebergOptions& options);
std::shared_ptr<duckdb::IcebergScanInfo> NamedScan(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& call,
  const std::string& name, const duckdb::IcebergOptions& options);

}  // namespace sdb::remote
