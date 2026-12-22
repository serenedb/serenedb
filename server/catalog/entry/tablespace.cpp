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

#include "server/catalog/entry/tablespace.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include <utility>

#include "server/catalog/store/database_directory.hpp"

namespace sdb::catalog {

void RequireUnreservedTablespaceName(std::string_view name) {
  if (name.starts_with("pg_")) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_RESERVED_NAME),
      ERR_MSG("unacceptable tablespace name \"", name, "\""),
      ERR_DETAIL("The prefix \"pg_\" is reserved for system tablespaces."));
  }
}

TablespaceCatalogEntry::TablespaceCatalogEntry(
  duckdb::Catalog& catalog, duckdb::CreateTablespaceInfo& info,
  std::string directory)
  : duckdb::InCatalogEntry{duckdb::CatalogType::TABLESPACE_ENTRY, catalog,
                           info.GetQualifiedName().Name(), info.oid},
    _location{info.location},
    _directory{std::move(directory)} {
  internal = info.internal;
  comment = info.comment;
  tags = info.tags;
  permissions = info.permissions;
}

std::unique_ptr<duckdb::CreateInfo> TablespaceCatalogEntry::GetInfo() const {
  auto info = std::make_unique<duckdb::CreateTablespaceInfo>();
  info->SetName(name);
  info->oid = oid;
  info->location = _location;
  info->comment = comment;
  info->tags = tags;
  return std::move(info);
}

void TablespaceCatalogEntry::OnDrop() {
  if (!internal && !_directory.empty()) {
    ReleaseLocation(_directory, oid);
  }
}

void TablespaceCatalogEntry::Rollback(duckdb::CatalogEntry& prev_entry) {
  if (!internal && !_directory.empty() && CreatedObject(prev_entry)) {
    ReleaseLocation(_directory, oid);
  }
}

std::unique_ptr<duckdb::CatalogEntry> TablespaceCatalogEntry::Copy(
  duckdb::ClientContext& context) const {
  auto info = GetInfo();
  auto& tablespace = info->Cast<duckdb::CreateTablespaceInfo>();
  tablespace.internal = internal;
  return std::make_unique<TablespaceCatalogEntry>(catalog, tablespace,
                                                  _directory);
}

}  // namespace sdb::catalog
