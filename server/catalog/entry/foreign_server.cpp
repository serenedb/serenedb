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

#include "catalog/entry/foreign_server.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/strip.h>

#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/main/attached_database.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/database_manager.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/parser/parsed_data/attach_info.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/boot.h"
#include "catalog/catalog.h"

namespace sdb::catalog {
namespace {

std::string ConnectionString(const ServerOptions& options) {
  return absl::StrJoin(options, " ", [](std::string* out, const auto& option) {
    absl::StrAppend(
      out, option.first, "='",
      absl::StrReplaceAll(option.second, {{"\\", "\\\\"}, {"'", "\\'"}}), "'");
  });
}

const duckdb::RoleAccess& OwnerAccess(duckdb::ClientContext& context,
                                      duckdb::idx_t owner) {
  return owner == 0 ? duckdb::RoleAccess::System()
                    : duckdb::Role(context, owner);
}

}  // namespace

void ForeignServerCatalogEntry::CheckRestrictedOwner(
  duckdb::optional_ptr<const duckdb::StorageExtension> storage) const {
  if (!storage || storage->user_options.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("permission denied for foreign-data wrapper ", _fdw_name),
      ERR_DETAIL("Only roles with the SUPERUSER attribute may "
                 "own a ",
                 _fdw_name, " server."));
  }
  bool password = false;
  for (const auto& [key, value] : _options) {
    if (!absl::c_linear_search(storage->user_options, key)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                      ERR_MSG("permission denied to use option \"", key, "\""),
                      ERR_DETAIL("Only roles with the SUPERUSER attribute may "
                                 "own a server that sets it."));
    }
    password |=
      absl::c_linear_search(storage->password_options, key) && !value.empty();
  }
  if (!password) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_S_R_E_PROHIBITED_SQL_STATEMENT_ATTEMPTED),
      ERR_MSG("password is required"),
      ERR_DETAIL("A server owned by a role without the SUPERUSER attribute "
                 "must set a password in its options."));
  }
}

void ForeignServerCatalogEntry::Attach(duckdb::ClientContext& context) const {
  Attach(context, OwnerAccess(context, permissions.owner),
         duckdb::OnCreateConflict::ERROR_ON_CONFLICT);
}

void ForeignServerCatalogEntry::Attach(
  duckdb::ClientContext& context, const duckdb::RoleAccess& owner,
  duckdb::OnCreateConflict on_conflict) const {
  const bool restricted = !owner.is_superuser;
  const std::string_view type = absl::StripSuffix(_fdw_name, "_fdw");
  const auto storage = duckdb::StorageExtension::Find(
    duckdb::DBConfig::GetConfig(context),
    duckdb::ExtensionHelper::ApplyExtensionAlias(std::string{type}));
  if (restricted) {
    CheckRestrictedOwner(storage.get());
  }
  duckdb::AttachInfo info;
  info.name = name;
  info.on_conflict = on_conflict;
  auto access_mode = duckdb::AccessMode::READ_WRITE;
  if (type == "clickhouse") {
    info.path = ConnectionString(_options);
  } else {
    for (const auto& [key, value] : _options) {
      info.options.emplace(key, duckdb::Value{value});
    }
    if (type == "iceberg") {
      auto warehouse = info.options.extract("warehouse");
      info.path = warehouse ? warehouse.mapped().ToString() : "";
    } else if (type == "duckdb" || type == "serenedb") {
      auto path = info.options.extract("path");
      if (!path) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
                        ERR_MSG("option \"path\" is required for ", _fdw_name));
      }
      info.path = path.mapped().ToString();
      access_mode = type == "serenedb" ? duckdb::AccessMode::READ_ONLY
                                       : duckdb::AccessMode::AUTOMATIC;
    }
    if (restricted) {
      for (const auto& [key, value] : storage->user_forced_options) {
        info.options.insert_or_assign(key, value);
      }
    }
  }
  const duckdb::ClientContext::AccessScope scope{.role = &owner,
                                                 .during_execution = true};
  const duckdb::ClientContext::AccessScopeGuard guard{
    restricted ? &context : nullptr, scope};
  catalog::Attach(context, info, type, access_mode,
                  duckdb::AttachVisibility::SHOWN, oid);
}

void ForeignServerCatalogEntry::FollowOwner(
  duckdb::ClientContext& context, duckdb::idx_t previous_owner) const {
  if (permissions.owner == previous_owner) {
    return;
  }
  const auto& owner = OwnerAccess(context, permissions.owner);
  if (owner.is_superuser != OwnerAccess(context, previous_owner).is_superuser) {
    Attach(context, owner, duckdb::OnCreateConflict::REPLACE_ON_CONFLICT);
  }
}

void FollowOwnerStatus(duckdb::ClientContext& context,
                       const duckdb::RoleAccess& owner) {
  std::vector<duckdb::reference<ForeignServerCatalogEntry>> servers;
  for (const auto& db :
       SereneDBDatabases(duckdb::DatabaseManager::Get(context))) {
    auto& catalog = db->GetCatalog().Cast<SereneDBCatalog>();
    catalog.Servers().Scan(
      catalog.GetCatalogTransaction(context), [&](duckdb::CatalogEntry& entry) {
        if (entry.permissions.owner == owner.role) {
          servers.emplace_back(entry.Cast<ForeignServerCatalogEntry>());
        }
      });
  }
  for (const auto& server : servers) {
    server.get().Attach(context, owner,
                        duckdb::OnCreateConflict::REPLACE_ON_CONFLICT);
  }
}

void ForeignServerCatalogEntry::OnDrop() {
  if (catalog.GetAttached().IsReadOnly()) {
    return;
  }
  auto& manager = duckdb::DatabaseManager::Get(catalog.GetDatabase());
  if (auto attached = manager.GetDatabase(name);
      attached && attached->ForeignServer() == duckdb::optional_idx{oid}) {
    attached = nullptr;
    if (auto detached = manager.DetachInternal(name)) {
      detached->MarkDetached(duckdb::DatabaseCloseAction::TRY_CHECKPOINT);
      duckdb::AttachedDatabase::InvokeCloseIfLastReference(
        detached, duckdb::DatabaseCloseAction::TRY_CHECKPOINT);
    }
  }
}

ForeignServerCatalogEntry::ForeignServerCatalogEntry(
  duckdb::Catalog& catalog, duckdb::CreateForeignServerInfo& info)
  : duckdb::InCatalogEntry{duckdb::CatalogType::FOREIGN_SERVER_ENTRY, catalog,
                           info.GetQualifiedName().Name(), info.oid},
    _server_type{info.server_type},
    _version{info.version},
    _fdw_name{info.fdw_name},
    _options{info.options} {
  comment = info.comment;
  tags = info.tags;
  permissions = info.permissions;
}

duckdb::unique_ptr<duckdb::CreateInfo> ForeignServerCatalogEntry::GetInfo()
  const {
  auto info = duckdb::make_uniq<duckdb::CreateForeignServerInfo>();
  info->SetName(name);
  info->server_type = _server_type;
  info->version = _version;
  info->fdw_name = _fdw_name;
  info->options = _options;
  SDB_IF_FAILURE("foreign_server_without_database_option") {
    info->options.erase("database");
  }
  SDB_IF_FAILURE("foreign_server_with_unknown_option") {
    info->options.emplace("option_from_a_newer_release", "on");
  }
  info->comment = comment;
  info->tags = tags;
  return std::move(info);
}

duckdb::unique_ptr<duckdb::CatalogEntry> ForeignServerCatalogEntry::Copy(
  duckdb::ClientContext& context) const {
  auto info = GetInfo();
  return duckdb::make_uniq<ForeignServerCatalogEntry>(
    catalog, info->Cast<duckdb::CreateForeignServerInfo>());
}

}  // namespace sdb::catalog
