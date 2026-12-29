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

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <string>
#include <string_view>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/opener_file_system.hpp"
#include "iresearch/runtime/remote_parent_folder.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/glob.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb {
namespace {

bool Covers(std::string_view granted, std::string_view path) {
  if (granted == path) {
    return true;
  }
  if (duckdb::HasRemoteParentFolder(path)) {
    return false;
  }
  if (!granted.empty() && absl::StartsWith(path, granted) &&
      (granted.ends_with('/') || path[granted.size()] == '/')) {
    return true;
  }
  return duckdb::FileSystem::HasGlob(granted) &&
         duckdb::Glob(path.data(), path.size(), granted.data(), granted.size());
}

}  // namespace

bool ConnectionContext::HidesSecrets() const {
  if (access_scope) {
    return access_scope->role && !access_scope->role->superuser;
  }
  const auto properties = ActiveStatementProperties();
  return properties && properties->hide_secrets;
}

catalog::SecretsOf ConnectionContext::SecretsFor(std::string_view path) const {
  if (HidesSecrets()) {
    return catalog::SecretsOf::Nobody;
  }
  if (access_scope) {
    return access_scope->secrets;
  }
  const auto properties = ActiveStatementProperties();
  if (!properties) {
    return catalog::SecretsOf::Session;
  }
  const auto stored = absl::c_any_of(
    properties->file_grants, [&](const duckdb::FileGrant& grant) {
      return grant.secrets == catalog::SecretsOf::InstanceOnly &&
             Covers(grant.path, path);
    });
  return stored ? catalog::SecretsOf::InstanceOnly
                : catalog::SecretsOf::Session;
}

duckdb::SettingLookupResult ConnectionContext::TryGetFileSetting(
  std::string_view name, duckdb::Value& result) const {
  const auto* option = duckdb::RuntimeConfig::GetOptionByName(name);
  if (!option || (option->access.secret && HidesSecrets())) {
    return {};
  }
  return SessionSettings::Read(*this, *option, result);
}

void ConnectionContext::UsePlanOnce() {
  if (!access_scope) {
    return;
  }
  if (auto* properties = access_scope->properties.get_mutable()) {
    absl::MutexLock lock{access_scope->recording};
    properties->always_require_rebind = true;
  }
}

void ConnectionContext::CheckFileAccess(const std::string& requested,
                                        duckdb::RoleCapability sufficient) {
  if (duckdb::OpenerFileSystem::IsClientStream(requested)) {
    return;
  }
  const auto holds = [&](const catalog::RoleAccess& role) {
    return role.superuser || role.Uses(sufficient);
  };
  if (!access_scope && holds(Role())) {
    return;
  }
  const auto path = irs::Runtime::Get().Config().SanitizeAllowedPath(requested);
  const auto covers = [&](std::string_view granted) {
    return Covers(granted, path);
  };
  const auto granted = [&](const duckdb::FileGrant& grant) {
    return (grant.capability & sufficient) != duckdb::RoleCapability::None &&
           covers(grant.path);
  };
  const auto allowed = [&] {
    if (!access_scope) {
      const auto properties = ActiveStatementProperties();
      return (properties &&
              (absl::c_any_of(properties->storage_locations, covers) ||
               absl::c_any_of(properties->file_grants, granted))) ||
             catalog::MadeRemoteFile(*this, path);
    }
    if (access_scope->catalog ||
        absl::c_any_of(access_scope->storage_locations, covers)) {
      return true;
    }
    const auto& current = Role();
    const auto& role = access_scope->role ? *access_scope->role : current;
    if (!holds(role)) {
      return false;
    }
    if (auto* properties = access_scope->properties.get_mutable()) {
      absl::MutexLock lock{access_scope->recording};
      properties->hide_secrets |= !role.superuser;
      const auto stored =
        access_scope->secrets == catalog::SecretsOf::InstanceOnly;
      if ((stored || &role != &current) &&
          absl::c_none_of(properties->file_grants, granted)) {
        properties->file_grants.emplace_back(path, sufficient,
                                             access_scope->secrets);
      }
    }
    return true;
  }();
  if (!allowed) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("permission denied to access \"", requested, "\""),
      ERR_DETAIL(sufficient == duckdb::RoleCapability::WriteServerFiles
                   ? "Only roles with privileges of the "
                     "\"pg_write_server_files\" role may write to server files "
                     "and URLs."
                   : "Only roles with privileges of the "
                     "\"pg_read_server_files\" role may read server files and "
                     "URLs."));
  }
}

}  // namespace sdb
