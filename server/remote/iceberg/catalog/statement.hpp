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
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "server/parser/info/alter.hpp"
#include "server/parser/info/alter_table.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/parser/info/create_view.hpp"
#include "server/remote/iceberg/catalog/change.hpp"
#include "server/remote/iceberg/catalog/table.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"
#include "server/remote/source.hpp"

namespace sdb::remote {

IcebergProperties PropertiesFrom(duckdb::ClientContext& context,
                                 const duckdb::ParsedOptions& given);
int32_t TakeNewFormat(duckdb::ClientContext& context,
                      IcebergProperties& properties);
std::shared_ptr<duckdb::IcebergTableMetadata> DraftTable(
  duckdb::ClientContext& context, const duckdb::CreateTableInfo& table);
std::shared_ptr<duckdb::IcebergTableMetadata> DraftTable(
  duckdb::ClientContext& context, const duckdb::CreateTableInfo& table,
  int32_t format, std::string location, IcebergProperties properties);
catalog::RemoteObject DraftView(const catalog::RemoteCall& call,
                                const duckdb::CreateViewInfo& view,
                                const catalog::RemotePath& target);
void WarnOfLosses(duckdb::ClientContext& context, std::string_view column,
                  const duckdb::LogicalType& type);
std::string CreateTableBody(const duckdb::IcebergTableMetadata& metadata,
                            std::string_view name, bool stage);
std::string CreateViewBody(const catalog::RemoteObject& view);
void AlterTable(duckdb::ClientContext& context, IcebergChange& change,
                const duckdb::AlterTableInfo& info);
void CommentOn(IcebergChange& change, const duckdb::CommentInfo& comment);

}  // namespace sdb::remote
