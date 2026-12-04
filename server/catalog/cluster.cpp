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

#include "catalog/cluster.h"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/time/time.h>

#include <cstdlib>
#include <duckdb/catalog/default/default_coordinate_systems.hpp>
#include <duckdb/catalog/default/default_functions.hpp>
#include <duckdb/catalog/default/default_table_functions.hpp>
#include <duckdb/catalog/default/default_types.hpp>
#include <duckdb/catalog/default/default_views.hpp>
#include <duckdb/catalog/entry_lookup_info.hpp>
#include <duckdb/catalog/role_graph.hpp>
#include <duckdb/common/enums/database_modification_type.hpp>
#include <duckdb/common/exception/catalog_exception.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/function/built_in_functions.hpp>
#include <duckdb/function/function_list.hpp>
#include <duckdb/main/attached_database.hpp>
#include <duckdb/main/database_manager.hpp>
#include <duckdb/parser/parsed_data/alter_info.hpp>
#include <duckdb/parser/parsed_data/alter_table_info.hpp>
#include <duckdb/parser/parsed_data/attach_info.hpp>
#include <duckdb/parser/parsed_data/create_database_info.hpp>
#include <duckdb/parser/parsed_data/create_role_info.hpp>
#include <duckdb/parser/parsed_data/create_schema_info.hpp>
#include <duckdb/parser/parsed_data/drop_info.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "backup/pg_control.h"
#include "catalog/boot.h"
#include "catalog/catalog.h"
#include "catalog/database_directory.h"
#include "catalog/dependency.h"
#include "catalog/entry/foreign_server.h"
#include "catalog/entry/job.h"
#include "catalog/entry/replication_lsn.h"
#include "catalog/schema.h"
#include "network/credentials.h"
#include "pg/catalog/oids.h"
#include "pg/catalog/utils/acl.h"
#include "pg/connection_context.h"
#include "pg/progress_registry.h"
#include "query/config.h"

namespace sdb::catalog {
namespace {

constexpr std::string_view kRootRole = "postgres";

struct PredefinedRole {
  duckdb::idx_t oid;
  std::string_view name;
  RoleOption options;
  std::span<const duckdb::idx_t> member_of;
};

#include "pg/catalog/generated/predefined_roles.gen.inc"

void RefuseDependents(duckdb::ClientContext& context, ClusterCatalog& cluster,
                      const duckdb::CatalogEntry& role) {
  std::vector<std::string> lines;
  std::vector<std::pair<duckdb::idx_t, size_t>> remote;
  size_t hidden = 0;
  const auto current = DefaultSereneDBCatalog(context);
  const auto local = current ? current->GetAttached().oid : pg::kInvalidOid;
  pg::VisitRoleReferences(
    context, role.oid, duckdb::Role(context),
    [&](const pg::RoleReference& reference,
        absl::FunctionRef<std::string()> describe) {
      if (!reference.shown) {
        ++hidden;
        return;
      }
      if (reference.dbid != pg::kInvalidOid && reference.dbid != local) {
        if (remote.empty() || remote.back().first != reference.dbid) {
          remote.emplace_back(reference.dbid, 0);
        }
        ++remote.back().second;
        return;
      }
      lines.push_back(
        absl::StrCat(reference.deptype == 'o' ? "owner of " : "privileges for ",
                     describe()));
    });
  cluster.Set(duckdb::CatalogType::ROLE_ENTRY)
    .Scan(
      cluster.GetCatalogTransaction(context),
      [&](duckdb::CatalogEntry& member) {
        for (const auto& edge : member.Cast<duckdb::RoleEntry>().MemberOf()) {
          if (edge.grantor == role.oid) {
            lines.push_back(absl::StrCat("privileges for membership of role ",
                                         member.name.GetIdentifierName(),
                                         " in role ",
                                         RolesOf(&context)->NameOf(edge.role)));
          }
        }
      });
  const auto databases =
    SereneDBDatabases(duckdb::DatabaseManager::Get(context));
  for (const auto& [dbid, count] : remote) {
    const auto database = absl::c_find_if(
      databases, [&](const auto& db) { return db->oid == dbid; });
    lines.push_back(absl::StrCat(count, count == 1 ? " object" : " objects",
                                 " in database ",
                                 (*database)->GetName().GetIdentifierName()));
  }
  if (hidden) {
    lines.push_back(OtherObjects(hidden));
  }
  if (lines.empty()) {
    return;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
                  ERR_MSG("role \"", role.name.GetIdentifierName(),
                          "\" cannot be dropped because some objects depend "
                          "on it"),
                  ERR_DETAIL(absl::StrJoin(lines, "\n")));
}

void AssignObjectOid(duckdb::Catalog& catalog, duckdb::CreateInfo& info) {
  if (!info.oid) {
    info.oid = duckdb::DatabaseManager::Get(catalog.GetDatabase()).NextOid();
  }
}

void AttachDatabaseCatalog(duckdb::ClientContext& context,
                           const duckdb::DatabaseEntry& database,
                           std::shared_ptr<DatabaseDirectory> directory,
                           bool durable) {
  auto& manager = duckdb::DatabaseManager::Get(context);
  if (auto attached = manager.GetDatabase(database.name)) {
    if (attached->oid == database.oid) {
      return;
    }
    manager.DetachDatabase(context, database.name,
                           duckdb::OnEntryNotFound::RETURN_NULL);
  }
  duckdb::AttachInfo info;
  info.name = database.name;
  duckdb::AttachOptions options{info.options, duckdb::AccessMode::READ_WRITE};
  options.create_catalog = [&](duckdb::AttachedDatabase& db) {
    db.oid = database.oid;
    return duckdb::InternalCatalog{
      .catalog =
        duckdb::make_uniq<SereneDBCatalog>(db, std::move(directory), durable),
      .transaction_manager = duckdb::make_uniq<TransactionManager>(db),
    };
  };
  manager.AttachDatabase(context, info, options);
}

std::string NormalizeLocation(std::string_view location) {
  const auto parsed = duckdb::Path::FromString(location);
  if (parsed.IsRemote()) {
    if (parsed.GetScheme() == duckdb::MemoryFileSystem::PREFIX) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
        ERR_MSG("tablespace location cannot be in memory"),
        ERR_DETAIL("Files under ", duckdb::MemoryFileSystem::PREFIX,
                   " are lost when the server stops."));
    }
    if (!parsed.HasAuthority()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
        ERR_MSG("tablespace location must name a bucket or container"));
    }
  } else if (!location.starts_with('/')) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                    ERR_MSG("tablespace location must be an absolute path"));
  }
  auto result = parsed.ToString();
  if (result.size() > 1 && result.back() == '/') {
    result.pop_back();
  }
  if (absl::c_linear_search(parsed.GetPathSegments(), kStoreDir)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                    ERR_MSG("tablespace location \"", result,
                            "\" is inside the files of a tablespace"));
  }
  return result;
}

void CreateTablespaceDirectory(const std::string& location) {
  auto& fs = StorageFileSystem();
  const bool remote = duckdb::Path::FromString(location).IsRemote();
  fs.CreateDirectoryExtended(
    location, {.mode = remote ? duckdb::CreateDirectoryMode::SINGLE
                              : duckdb::CreateDirectoryMode::RECURSIVE,
               .sync = true});
  ClaimLocation(location);
  fs.CreateDirectoryExtended(
    StoreDirOf(location),
    {.mode = duckdb::CreateDirectoryMode::SINGLE, .sync = true});
}

class BuiltinTablespaces final : public duckdb::DefaultGenerator {
 public:
  BuiltinTablespaces(duckdb::Catalog& catalog, std::string default_directory)
    : duckdb::DefaultGenerator{catalog},
      _default_directory{std::move(default_directory)} {}

  duckdb::unique_ptr<duckdb::CatalogEntry> CreateDefaultEntry(
    duckdb::CatalogTransaction, const duckdb::Identifier& name) final {
    duckdb::CreateTablespaceInfo info;
    info.SetName(name);
    info.internal = true;
    info.permissions.owner = pg::kRootUser;
    if (name == kDefault) {
      info.oid = pg::kPgDefaultTablespace;
      return duckdb::make_uniq<TablespaceCatalogEntry>(catalog, info,
                                                       _default_directory);
    }
    if (name == kGlobal) {
      info.oid = pg::kPgGlobalTablespace;
      return duckdb::make_uniq<TablespaceCatalogEntry>(catalog, info,
                                                       std::string{});
    }
    return nullptr;
  }

  duckdb::vector<duckdb::Identifier> GetDefaultEntries() final {
    return {duckdb::Identifier{kDefault}, duckdb::Identifier{kGlobal}};
  }

  bool LockDuringCreate() const final { return true; }

 private:
  static constexpr const char* kDefault = "pg_default";
  static constexpr const char* kGlobal = "pg_global";

  std::string _default_directory;
};

void RequireDatabaseUnused(duckdb::ClientContext& context,
                           duckdb::AttachedDatabase& database) {
  if (duckdb::DatabaseManager::GetDefaultDatabase(context) ==
        database.GetName() ||
      ConnectionContext::Get(context).GetDatabaseId() == database.oid) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                    ERR_MSG("cannot drop the currently open database"));
  }
  auto& catalog = database.GetCatalog().Cast<SereneDBCatalog>();
  size_t subscriptions = 0;
  catalog.Subscriptions().Scan(catalog.GetCatalogTransaction(context),
                               [&](duckdb::CatalogEntry&) { ++subscriptions; });
  if (subscriptions != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("database \"", database.GetName().GetIdentifierName(),
              "\" is being used by logical replication subscription"),
      ERR_DETAIL(subscriptions == 1 ? std::string{"There is 1 subscription."}
                                    : absl::StrCat("There are ", subscriptions,
                                                   " subscriptions.")));
  }
  const auto others = pg::ProgressRegistry::Instance().OtherSessions(
    static_cast<int64_t>(database.oid),
    ConnectionContext::Get(context).GetBackendPid(), absl::Seconds(5));
  if (others == 0) {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_OBJECT_IN_USE),
    ERR_MSG("database \"", database.GetName().GetIdentifierName(),
            "\" is being accessed by other users"),
    ERR_DETAIL(others == 1 ? std::string{"There is 1 other session using "
                                         "the database."}
                           : absl::StrCat("There are ", others,
                                          " other sessions using the "
                                          "database.")));
}

struct MembershipGrant {
  duckdb::Identifier member;
  duckdb::idx_t member_oid;
  duckdb::idx_t grantor;
  bool admin;
};

enum class RevokePlan : uint8_t {
  Keep,
  RevokeAdmin,
  Revoke,
};

std::vector<MembershipGrant> GrantsOf(EntrySet& roles,
                                      duckdb::CatalogTransaction transaction,
                                      duckdb::idx_t granted) {
  std::vector<MembershipGrant> grants;
  roles.Scan(transaction, [&](duckdb::CatalogEntry& entry) {
    for (const auto& edge : entry.Cast<duckdb::RoleEntry>().MemberOf()) {
      if (edge.role == granted) {
        grants.push_back(
          {entry.name, entry.oid, edge.grantor, edge.admin_option});
      }
    }
  });
  return grants;
}

void PlanRevoke(std::span<const MembershipGrant> grants,
                std::vector<RevokePlan>& plans, size_t index, bool admin_only,
                bool cascade) {
  if (plans[index] == RevokePlan::Revoke ||
      (plans[index] == RevokePlan::RevokeAdmin && admin_only)) {
    return;
  }
  if (!grants[index].admin) {
    if (!admin_only) {
      plans[index] = RevokePlan::Revoke;
    }
    return;
  }
  plans[index] = admin_only ? RevokePlan::RevokeAdmin : RevokePlan::Revoke;
  const auto holder = grants[index].member_oid;
  for (size_t i = 0; i < grants.size(); ++i) {
    if (grants[i].member_oid == holder && grants[i].admin &&
        plans[i] == RevokePlan::Keep) {
      return;
    }
  }
  for (size_t i = 0; i < grants.size(); ++i) {
    if (grants[i].grantor != holder || plans[i] == RevokePlan::Revoke) {
      continue;
    }
    if (!cascade) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
                      ERR_MSG("dependent privileges exist"),
                      ERR_HINT("Use CASCADE to revoke them too."));
    }
    PlanRevoke(grants, plans, i, false, cascade);
  }
}

}  // namespace

void ClusterCatalog::Initialize(bool load_builtin) {
  _tablespaces.SetDefaults(
    duckdb::make_uniq<BuiltinTablespaces>(*this, _layout.directory));
  auto data = duckdb::CatalogTransaction::GetSystemTransaction(GetDatabase());
  _tablespaces.CreateDefaults(data);
  for (const auto* name : {"information_schema", "pg_catalog"}) {
    duckdb::CreateSchemaInfo info;
    info.SetQualifiedName(
      duckdb::QualifiedName({duckdb::Identifier{name}}, duckdb::Identifier()));
    info.internal = true;
    info.on_conflict = duckdb::OnCreateConflict::IGNORE_ON_CONFLICT;
    CreateSchema(data, info);
  }
  ScanSchemas([&](Schema& schema) {
    schema.Set(duckdb::CatalogType::TABLE_ENTRY)
      .SetDefaults(
        duckdb::make_uniq<duckdb::DefaultViewGenerator>(*this, schema));
    schema.Set(duckdb::CatalogType::TABLE_FUNCTION_ENTRY)
      .SetDefaults(duckdb::make_uniq<duckdb::DefaultTableFunctionGenerator>(
        *this, schema));
    schema.Set(duckdb::CatalogType::SCALAR_FUNCTION_ENTRY)
      .SetDefaults(
        duckdb::make_uniq<duckdb::DefaultFunctionGenerator>(*this, schema));
    schema.Set(duckdb::CatalogType::COORDINATE_SYSTEM_ENTRY)
      .SetDefaults(duckdb::make_uniq<duckdb::DefaultCoordinateSystemGenerator>(
        *this, schema));
    schema.Set(duckdb::CatalogType::TYPE_ENTRY)
      .SetDefaults(
        duckdb::make_uniq<duckdb::DefaultTypeGenerator>(*this, schema));
  });
  if (!load_builtin) {
    return;
  }
  duckdb::BuiltinFunctions builtin{data, *this};
  builtin.Initialize();
  duckdb::FunctionList::RegisterFunctions(*this, data);
}

EntrySet* ClusterCatalog::FindSet(duckdb::CatalogType type) {
  switch (type) {
    case duckdb::CatalogType::ROLE_ENTRY:
      return &_roles;
    case duckdb::CatalogType::DATABASE_ENTRY:
      return &_databases;
    case duckdb::CatalogType::REPLICATION_ORIGIN_ENTRY:
      return &_origins;
    case duckdb::CatalogType::TABLESPACE_ENTRY:
      return &_tablespaces;
    default:
      return BaseCatalog::FindSet(type);
  }
}

void ClusterCatalog::OnCommit() { PublishSecurity(); }

void ClusterCatalog::PublishSecurity() {
  auto& db = GetDatabase();
  auto& transactions = Transactions::Get();
  if (db.SecurityCurrent(transactions.CatalogVersion())) {
    return;
  }
  const CommittedView view;
  db.PublishSecurity(
    duckdb::SecuritySnapshot::Build(*this, view.Transaction(db)),
    transactions.CatalogEpoch(view.Snapshot()));
}

void ClusterCatalog::Bootstrap(duckdb::ClientContext& context,
                               bool default_database) {
  const auto transaction = GetCatalogTransaction(context);
  const duckdb::Identifier root{kRootRole};
  if (!_roles.Get(transaction, root)) {
    duckdb::CreateRoleInfo info;
    info.SetName(root);
    info.oid = pg::kRootUser;
    info.options = RoleOption::Superuser | RoleOption::Inherit |
                   RoleOption::CreateRole | RoleOption::CreateDb |
                   RoleOption::Login | RoleOption::Replication |
                   RoleOption::BypassRls;
    if (const char* password = std::getenv("POSTGRES_PASSWORD");
        password && *password) {
      info.password = StoredPassword(context, kRootRole, password);
      SDB_INFO(STARTUP, "bootstrap: initial password set for role '", kRootRole,
               "' from POSTGRES_PASSWORD");
    }
    DeclareModified(transaction, *this);
    _roles.Create(transaction,
                  duckdb::make_uniq<duckdb::RoleEntry>(*this, info));
  }
  for (const auto& predefined : kPredefinedRoles) {
    const duckdb::Identifier name{predefined.name};
    if (_roles.Get(transaction, name)) {
      continue;
    }
    duckdb::CreateRoleInfo info;
    info.SetName(name);
    info.oid = predefined.oid;
    info.options = predefined.options;
    for (const auto role : predefined.member_of) {
      info.member_of.push_back({.role = role, .grantor = pg::kRootUser});
    }
    DeclareModified(transaction, *this);
    _roles.Create(transaction,
                  duckdb::make_uniq<duckdb::RoleEntry>(*this, info));
  }
  const duckdb::Identifier postgres{irs::StaticStrings::kDefaultDatabase};
  if (default_database && !_databases.Get(transaction, postgres)) {
    duckdb::CreateDatabaseInfo info;
    info.SetName(postgres);
    info.oid = pg::kPgPostgresDatabase;
    info.permissions.owner = pg::kRootUser;
    CreateDatabase(transaction, info);
  }
}

void ClusterCatalog::Alter(duckdb::CatalogTransaction transaction,
                           duckdb::AlterInfo& info) {
  switch (info.type) {
    case duckdb::AlterType::ALTER_OWNED: {
      const auto& owned = info.Cast<duckdb::AlterOwnedInfo>();
      if (owned.new_owner.empty()) {
        DropOwned(transaction, owned);
      } else {
        ReassignOwned(transaction, owned);
      }
      return;
    }
    case duckdb::AlterType::ALTER_ROLE:
      AlterRole(transaction, info.Cast<duckdb::AlterRoleInfo>());
      return;
    default:
      ApplyAlter(transaction, info);
  }
}

void ClusterCatalog::AlterRole(duckdb::CatalogTransaction transaction,
                               duckdb::AlterRoleInfo& info) {
  if (info.revoke && !info.grant_role.empty() &&
      info.bind_mode == duckdb::AlterBindMode::BIND_ON_ALTER) {
    RevokeMembership(transaction, info);
    return;
  }
  if (!HasOption(info.set_options | info.clear_options,
                 RoleOption::Superuser) ||
      info.bind_mode != duckdb::AlterBindMode::BIND_ON_ALTER) {
    ApplyAlter(transaction, info);
    return;
  }
  const auto& name = info.GetQualifiedName().Name();
  const auto previous = _roles.Get(transaction, name);
  const bool was_superuser =
    previous && previous->Cast<duckdb::RoleEntry>().IsSuperuser();
  ApplyAlter(transaction, info);
  const auto& role = _roles.Get(transaction, name)->Cast<duckdb::RoleEntry>();
  if (role.IsSuperuser() != was_superuser) {
    const auto security = duckdb::SecuritySnapshot::Build(*this, transaction);
    FollowOwnerStatus(transaction.GetContext(), *security->Access(role.oid));
    SyncSubscriptionsOwnedBy(transaction.GetContext(), role.oid);
  }
}

void ClusterCatalog::ScanOwned(
  duckdb::CatalogTransaction transaction,
  const std::function<void(duckdb::CatalogEntry&)>& callback) {
  for (const auto type : {duckdb::CatalogType::DATABASE_ENTRY,
                          duckdb::CatalogType::TABLESPACE_ENTRY}) {
    Set(type).Scan(transaction, [&](duckdb::CatalogEntry& entry) {
      if (!entry.internal) {
        callback(entry);
      }
    });
  }
}

void ClusterCatalog::ReassignOwned(duckdb::CatalogTransaction transaction,
                                   const duckdb::AlterOwnedInfo& info) {
  for (const auto& object : info.objects) {
    if (duckdb::ObjectKindOf(object.type).container !=
        duckdb::ObjectContainer::CLUSTER) {
      continue;
    }
    duckdb::AlterPermissionsInfo alter{object.type, object.name};
    alter.new_owner = info.new_owner;
    alter.new_owner_id = info.new_owner_id;
    Alter(transaction, alter);
  }
}

void ClusterCatalog::DropOwned(duckdb::CatalogTransaction transaction,
                               const duckdb::AlterOwnedInfo& info) {
  std::vector<duckdb::unique_ptr<duckdb::AlterInfo>> alters;
  ScanOwned(transaction, [&](duckdb::CatalogEntry& entry) {
    for (const auto role : info.role_ids) {
      if (entry.permissions.owner == role ||
          absl::c_none_of(entry.permissions.acl,
                          [&](const duckdb::AclItem& item) {
                            return item.grantee == role;
                          })) {
        continue;
      }
      auto alter = duckdb::make_uniq<duckdb::AlterPermissionsInfo>(
        entry.type,
        duckdb::QualifiedName{GetName(), duckdb::Identifier{}, entry.name});
      alter->privileges = duckdb::ObjectKindOf(entry.type).privileges;
      alter->revoke = true;
      alter->cascade = true;
      alter->grantee_id = role;
      alter->grantors = info.grantors;
      alter->best_grantor = true;
      alters.push_back(std::move(alter));
    }
  });
  _roles.Scan(transaction, [&](duckdb::CatalogEntry& member) {
    for (const auto& edge : member.Cast<duckdb::RoleEntry>().MemberOf()) {
      if (!absl::c_linear_search(info.role_ids, edge.grantor)) {
        continue;
      }
      auto alter = duckdb::make_uniq<duckdb::AlterRoleInfo>(member.name);
      alter->grant_role_id = edge.role;
      alter->grantor_id = edge.grantor;
      alter->revoke = true;
      alters.push_back(std::move(alter));
    }
  });
  for (auto& alter : alters) {
    Alter(transaction, *alter);
  }
}

void ClusterCatalog::RevokeMembership(duckdb::CatalogTransaction transaction,
                                      duckdb::AlterRoleInfo& alter) {
  const auto granted = _roles.Get(transaction, alter.grant_role.name);
  const auto member = _roles.Get(transaction, alter.GetQualifiedName().Name());
  if (!granted || !member || !alter.grantor_id ||
      (alter.option_only && alter.admin_option != 0)) {
    ApplyAlter(transaction, alter);
    return;
  }
  const auto grants = GrantsOf(_roles, transaction, granted->oid);
  const auto target =
    absl::c_find_if(grants, [&](const MembershipGrant& grant) {
      return grant.member_oid == member->oid &&
             grant.grantor == alter.grantor_id;
    });
  if (target == grants.end()) {
    ApplyAlter(transaction, alter);
    return;
  }
  std::vector<RevokePlan> plans(grants.size(), RevokePlan::Keep);
  const size_t revoked = target - grants.begin();
  PlanRevoke(grants, plans, revoked, alter.option_only, alter.cascade);
  ApplyAlter(transaction, alter);
  for (size_t i = 0; i < grants.size(); ++i) {
    if (i == revoked || plans[i] != RevokePlan::Revoke) {
      continue;
    }
    duckdb::AlterRoleInfo cascaded{grants[i].member};
    cascaded.grant_role_id = granted->oid;
    cascaded.grantor_id = grants[i].grantor;
    cascaded.revoke = true;
    ApplyAlter(transaction, cascaded);
  }
}

void ClusterCatalog::ApplyAlter(duckdb::CatalogTransaction transaction,
                                duckdb::AlterInfo& info) {
  switch (const auto type = info.GetCatalogType()) {
    case duckdb::CatalogType::ROLE_ENTRY:
      if (info.type == duckdb::AlterType::ALTER_ROLE) {
        auto& alter = info.Cast<duckdb::AlterRoleInfo>();
        if (alter.bind_mode != duckdb::AlterBindMode::SKIP_BINDING) {
          alter.grantor_specific = true;
          SDB_IF_FAILURE("role_membership_unscoped") {
            alter.grantor_specific = false;
          }
        }
        PrepareRoleAlter(transaction, alter);
      }
      AlterIn(Set(type), transaction, info);
      return;
    case duckdb::CatalogType::DATABASE_ENTRY:
      if (info.type == duckdb::AlterType::ALTER_DATABASE_SETTINGS) {
        PrepareDatabaseAlter(transaction,
                             info.Cast<duckdb::AlterDatabaseSettingsInfo>());
      }
      AlterIn(Set(type), transaction, info);
      return;
    case duckdb::CatalogType::TABLESPACE_ENTRY:
      if (info.type == duckdb::AlterType::ALTER_TABLESPACE) {
        RequireUnreservedTablespaceName(info.GetNewName()->GetIdentifierName());
      }
      AlterIn(Set(type), transaction, info);
      return;
    default:
      BaseCatalog::Alter(transaction, info);
  }
}

void ClusterCatalog::PrepareDatabaseAlter(
  duckdb::CatalogTransaction transaction,
  const duckdb::AlterDatabaseSettingsInfo& alter) {
  if (!alter.set_allow_connections || alter.allow_connections) {
    return;
  }
  const auto database =
    _databases.Get(transaction, alter.GetQualifiedName().Name());
  if (database &&
      ConnectionContext::Get(transaction.GetContext()).GetDatabaseId() ==
        database->oid) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot disallow connections for current database"));
  }
}

void ClusterCatalog::PrepareRoleAlter(duckdb::CatalogTransaction transaction,
                                      duckdb::AlterRoleInfo& alter) {
  const auto found = _roles.Get(transaction, alter.GetQualifiedName().Name());
  if (!found) {
    return;
  }
  const auto& role = found->Cast<duckdb::RoleEntry>();
  auto& context = transaction.GetContext();
  if (!alter.new_name.empty()) {
    RequireUnreservedRoleName(alter.new_name);
    const auto& session = ConnectionContext::Get(context);
    if (role.oid == session.GetRoleId() ||
        role.oid == session.GetSessionRoleId()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("session user cannot be renamed"));
    }
    if (role.oid == pg::kRootUser) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_IN_USE),
        ERR_MSG("cannot rename role \"", role.name.GetIdentifierName(),
                "\" because it is required by the database system"));
    }
    if (network::IsMd5Verifier(role.Password())) {
      alter.set_password = true;
      alter.null_password = true;
      alter.password.clear();
      ConnectionContext::Get(context).AddNotice(
        SQL_ERROR_DATA(ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
                       ERR_MSG("MD5 password cleared because of role rename")));
    }
  }
  if (alter.set_password && !alter.null_password) {
    alter.password =
      StoredPassword(context, role.name.GetIdentifierName(), alter.password);
    alter.null_password = alter.password.empty();
  }
  if (alter.grant_role.empty() || alter.grant_role_id != 0) {
    return;
  }
  const auto& granted = alter.grant_role.name;
  auto target = _roles.Get(transaction, granted);
  if (!target) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG("role \"", granted.GetIdentifierName(), "\" does not exist"));
  }
  const auto roles = duckdb::SecuritySnapshot::Build(*this, transaction);
  const auto target_access = roles->Access(target->oid);
  if (!alter.revoke &&
      (role.oid == target->oid ||
       (target_access && target_access->BelongsTo(role.oid)))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
                    ERR_MSG("role \"", target->name.GetIdentifierName(),
                            "\" is a member of role \"",
                            role.name.GetIdentifierName(), "\""));
  }
  alter.grant_role_id = target->oid;
  if (!alter.grantor_id) {
    alter.grantor_id = GrantorOfMembership(context);
    if (alter.grantor_id != pg::kRootUser) {
      if (const auto admin = roles->BestAdmin(alter.grantor_id, target->oid);
          admin.IsValid()) {
        alter.grantor_id = admin.GetIndex();
      }
    }
  }
  if (alter.revoke || alter.admin_option != 1 ||
      alter.grantor_id == pg::kRootUser) {
    return;
  }
  const auto grants = GrantsOf(_roles, transaction, target->oid);
  std::vector<RevokePlan> plans(grants.size(), RevokePlan::Keep);
  const auto plan = [&](duckdb::idx_t member) {
    if (member == pg::kRootUser) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
        ERR_MSG("ADMIN option cannot be granted back to your own grantor"));
    }
    for (size_t i = 0; i < grants.size(); ++i) {
      if (grants[i].member_oid == member) {
        PlanRevoke(grants, plans, i, false, true);
      }
    }
  };
  if (alter.members.empty()) {
    plan(role.oid);
  }
  for (const auto& member : alter.members) {
    if (const auto entry = _roles.Get(transaction, member.name)) {
      plan(entry->oid);
    }
  }
  for (size_t i = 0; i < grants.size(); ++i) {
    if (grants[i].member_oid == alter.grantor_id && grants[i].admin &&
        plans[i] == RevokePlan::Keep) {
      return;
    }
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
    ERR_MSG("ADMIN option cannot be granted back to your own grantor"));
}

duckdb::optional_ptr<duckdb::CatalogEntry> ClusterCatalog::CreateRole(
  duckdb::CatalogTransaction transaction, duckdb::CreateRoleInfo& info) {
  DeclareModified(transaction, *this);
  RequireUnreservedRoleName(info.GetQualifiedName().Name());
  AssignObjectOid(*this, info);
  auto& context = transaction.GetContext();
  if (!info.password.empty()) {
    info.password = StoredPassword(
      context, info.GetQualifiedName().Name().GetIdentifierName(),
      info.password);
  }
  auto entry = duckdb::make_uniq<duckdb::RoleEntry>(*this, info);
  duckdb::optional_ptr<duckdb::CatalogEntry> role = entry.get();
  if (!_roles.Create(transaction, std::move(entry))) {
    if (info.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT) {
      return nullptr;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
      ERR_MSG("role \"", info.GetQualifiedName().Name().GetIdentifierName(),
              "\" already exists"));
  }
  const auto grant = [&](const duckdb::Identifier& member,
                         const duckdb::Identifier& granted, bool admin) {
    duckdb::AlterRoleInfo alter{member};
    alter.grant_role = duckdb::RoleSpec{granted};
    alter.admin_option = admin;
    ApplyAlter(transaction, alter);
  };
  for (const auto& spec : info.in_roles) {
    grant(role->name, spec.name, false);
  }
  if (const auto creator = GrantorOfMembership(context);
      creator != pg::kRootUser) {
    duckdb::AlterRoleInfo alter{
      duckdb::Identifier{RolesOf(&context)->NameOf(creator)}};
    alter.grant_role = duckdb::RoleSpec{role->name};
    alter.grantor_id = pg::kRootUser;
    alter.admin_option = true;
    alter.inherit_option = false;
    alter.set_option = false;
    ApplyAlter(transaction, alter);
    if (const auto self_grant = GetCreateroleSelfGrant(context);
        self_grant.inherit || self_grant.set) {
      duckdb::AlterRoleInfo own{alter.GetQualifiedName().Name()};
      own.grant_role = alter.grant_role;
      own.grantor_id = creator;
      own.admin_option = false;
      own.inherit_option = self_grant.inherit;
      own.set_option = self_grant.set;
      ApplyAlter(transaction, own);
    }
  }
  for (const auto& spec : info.role_members) {
    grant(spec.name, role->name, false);
  }
  for (const auto& spec : info.admin_members) {
    grant(spec.name, role->name, true);
  }
  return role;
}

void ClusterCatalog::DropRole(duckdb::CatalogTransaction transaction,
                              const duckdb::DropInfo& info) {
  DeclareModified(transaction, *this,
                  duckdb::DatabaseModificationType::DROP_CATALOG_ENTRY);
  auto& context = transaction.GetContext();
  const auto& session = ConnectionContext::Get(context);
  std::vector<duckdb::idx_t> dropped;
  for (const auto& object : info.objects) {
    const auto& name = object.name.Name();
    auto role = _roles.Get(transaction, name);
    if (!role) {
      if (info.if_not_found == duckdb::OnEntryNotFound::RETURN_NULL) {
        continue;
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("role \"", name.GetIdentifierName(), "\" does not exist"));
    }
    if (role->oid == session.GetRoleId() ||
        role->oid == session.GetSessionRoleId() ||
        role->oid == session.GetLoginRoleId()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                      ERR_MSG("current user cannot be dropped"));
    }
    if (role->oid == pg::kRootUser) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_IN_USE),
        ERR_MSG("cannot drop role \"", role->name.GetIdentifierName(),
                "\" because it is required by the database system"));
    }
    if (!absl::c_linear_search(dropped, role->oid)) {
      dropped.push_back(role->oid);
    }
  }
  struct Membership {
    duckdb::Identifier member;
    duckdb::idx_t role;
  };
  std::vector<Membership> memberships;
  std::vector<duckdb::Identifier> names;
  _roles.Scan(transaction, [&](duckdb::CatalogEntry& other) {
    const bool listed = absl::c_linear_search(dropped, other.oid);
    if (listed) {
      names.push_back(other.name);
    }
    std::vector<duckdb::idx_t> granted;
    for (const auto& membership : other.Cast<duckdb::RoleEntry>().MemberOf()) {
      if ((listed || absl::c_linear_search(dropped, membership.role)) &&
          !absl::c_linear_search(granted, membership.role)) {
        granted.push_back(membership.role);
        memberships.push_back({other.name, membership.role});
      }
    }
  });
  for (const auto& membership : memberships) {
    duckdb::AlterRoleInfo alter{membership.member};
    alter.grant_role_id = membership.role;
    alter.revoke = true;
    ApplyAlter(transaction, alter);
  }
  struct Setting {
    duckdb::Identifier database;
    duckdb::idx_t role;
  };
  std::vector<Setting> settings;
  _databases.Scan(transaction, [&](duckdb::CatalogEntry& database) {
    for (const auto& row : database.Cast<duckdb::DatabaseEntry>().Settings()) {
      if (absl::c_linear_search(dropped, row.role)) {
        settings.push_back({database.name, row.role});
      }
    }
  });
  for (const auto& setting : settings) {
    duckdb::AlterDatabaseSettingsInfo alter{setting.database};
    alter.role_id = setting.role;
    alter.reset_all_config = true;
    ApplyAlter(transaction, alter);
  }
  for (const auto& name : names) {
    RefuseDependents(context, *this, *_roles.Get(transaction, name));
  }
  for (const auto& name : names) {
    _roles.Drop(transaction, name);
  }
}

duckdb::optional_ptr<duckdb::CatalogEntry> ClusterCatalog::CreateDatabase(
  duckdb::CatalogTransaction transaction, duckdb::CreateDatabaseInfo& info) {
  for (auto& [name, value] : info.options) {
    value = connector::ValidateSetting(transaction.GetContext(), name, value);
  }
  DeclareModified(transaction, *this);
  AssignObjectOid(*this, info);
  if (const auto requested =
        std::exchange(info.tablespace, duckdb::Identifier{});
      !requested.empty()) {
    auto& tablespace = Tablespace(transaction, requested);
    if (tablespace.oid == pg::kPgGlobalTablespace) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("pg_global cannot be used as default tablespace"));
    }
    if (tablespace.oid != pg::kPgDefaultTablespace) {
      info.dependencies.AddDependency(tablespace);
    }
    info.tablespace_oid = tablespace.oid;
  }
  if (!info.tablespace_oid) {
    info.tablespace_oid = pg::kPgDefaultTablespace;
  }
  auto entry = duckdb::make_uniq<duckdb::DatabaseEntry>(*this, info);
  auto& database = *entry;
  const auto attached = duckdb::DatabaseManager::Get(transaction.GetContext())
                          .GetDatabase(info.GetQualifiedName().Name());
  if ((attached && (!IsSereneDB(attached->GetCatalog()) ||
                    attached->ForeignServer().IsValid())) ||
      !_databases.Create(transaction, std::move(entry))) {
    if (info.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT) {
      return nullptr;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DUPLICATE_DATABASE),
      ERR_MSG("database \"", info.GetQualifiedName().Name().GetIdentifierName(),
              "\" already exists"));
  }
  SDB_IF_FAILURE("unable_to_create") {
    THROW_SQL_ERROR(ERR_MSG("internal error"));
  }
  AttachDatabaseCatalog(transaction.GetContext(), database,
                        DirectoryOf(transaction, database),
                        !_layout.InMemory());
  return &database;
}

void ClusterCatalog::DropDatabase(duckdb::CatalogTransaction transaction,
                                  duckdb::DropInfo& info) {
  auto& context = transaction.GetContext();
  ConnectionContext::Get(context).PreventInTransactionBlock("DROP DATABASE");
  if (auto database = duckdb::DatabaseManager::Get(context).GetDatabase(
        info.GetQualifiedName().Name());
      database && IsSereneDB(database->GetCatalog()) &&
      !database->IsReadOnly()) {
    RequireDatabaseUnused(context, *database);
  }
  if (auto entry =
        _databases.Get(transaction, info.GetQualifiedName().Name())) {
    DropDependents(transaction, *entry, info.cascade);
  }
  if (!DropFrom(_databases, transaction, duckdb::CatalogType::DATABASE_ENTRY,
                info)) {
    return;
  }
  auto& manager = duckdb::DatabaseManager::Get(context);
  if (auto attached = manager.GetDatabase(info.GetQualifiedName().Name());
      attached && IsSereneDB(attached->GetCatalog())) {
    ForEachJob(attached->GetCatalog().Cast<BaseCatalog>(),
               [](JobCatalogEntry& job) { job.OnDrop(); });
  }
  manager.DetachDatabase(context, info.GetQualifiedName().Name(),
                         duckdb::OnEntryNotFound::RETURN_NULL);
}

duckdb::optional_ptr<duckdb::CatalogEntry>
ClusterCatalog::CreateReplicationOrigin(
  duckdb::CatalogTransaction transaction,
  duckdb::CreateReplicationOriginInfo& info) {
  AssignObjectOid(*this, info);
  return AddTo(_origins, transaction,
               duckdb::make_uniq<ReplicationOriginEntry>(*this, info),
               info.on_conflict);
}

void ClusterCatalog::DropReplicationOrigin(
  duckdb::CatalogTransaction transaction, duckdb::DropInfo& info) {
  DropFrom(_origins, transaction, duckdb::CatalogType::REPLICATION_ORIGIN_ENTRY,
           info);
}

duckdb::optional_ptr<duckdb::CatalogEntry> ClusterCatalog::CreateTablespace(
  duckdb::CatalogTransaction transaction, duckdb::CreateTablespaceInfo& info) {
  auto& context = transaction.GetContext();
  ConnectionContext::Get(context).PreventInTransactionBlock(
    "CREATE TABLESPACE");
  if (!duckdb::DBConfig::GetConfig(context).CanAccessFile(
        duckdb::FileSystem::GetFileSystem(context).CanonicalizePath(
          info.location),
        duckdb::FileType::FILE_TYPE_DIR)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("cannot access directory \"", info.location,
                            "\": file system operations are disabled by "
                            "configuration"));
  }
  DeclareModified(transaction, *this);
  const auto& name = info.GetQualifiedName().Name();
  RequireUnreservedTablespaceName(name.GetIdentifierName());
  const auto exists = [&] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
      ERR_MSG("tablespace \"", name.GetIdentifierName(), "\" already exists"));
  };
  if (_tablespaces.Get(transaction, name)) {
    exists();
  }
  info.location = NormalizeLocation(info.location);
  std::string_view user;
  _tablespaces.Scan(transaction, [&](duckdb::CatalogEntry& entry) {
    if (entry.Cast<TablespaceCatalogEntry>().Location() == info.location) {
      user = entry.name.GetIdentifierName();
    }
  });
  if (!user.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                    ERR_MSG("tablespace location \"", info.location,
                            "\" is already used by tablespace \"", user, "\""));
  }
  if (const auto kind = _layout.KindOf(info.location); !kind.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                    ERR_MSG("tablespace location \"", info.location, "\" is ",
                            kind, " of this server"));
  }
  AssignObjectOid(*this, info);
  auto entry =
    duckdb::make_uniq<TablespaceCatalogEntry>(*this, info, info.location);
  auto& tablespace = *entry;
  if (!_tablespaces.Create(transaction, std::move(entry))) {
    exists();
  }
  CreateTablespaceDirectory(info.location);
  return &tablespace;
}

void ClusterCatalog::DropTablespace(duckdb::CatalogTransaction transaction,
                                    duckdb::DropInfo& info) {
  ConnectionContext::Get(transaction.GetContext())
    .PreventInTransactionBlock("DROP TABLESPACE");
  DeclareModified(transaction, *this,
                  duckdb::DatabaseModificationType::DROP_CATALOG_ENTRY);
  const auto& name = info.GetQualifiedName().Name();
  if (info.if_not_found != duckdb::OnEntryNotFound::THROW_EXCEPTION &&
      !_tablespaces.Get(transaction, name)) {
    return;
  }
  auto& tablespace = Tablespace(transaction, name);
  SDB_PARK_ONCE_ON_FAILURE("pause_tablespace_drop");
  bool placed = false;
  ScanDependents(
    transaction, tablespace,
    [&](duckdb::CatalogEntry&, const duckdb::DependencyDependentFlags&) {
      placed = true;
    });
  if (placed) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("tablespace \"", name.GetIdentifierName(), "\" is not empty"));
  }
  _tablespaces.Drop(transaction, name);
}

TablespaceCatalogEntry& ClusterCatalog::Tablespace(
  duckdb::CatalogTransaction transaction, duckdb::idx_t oid) {
  if (auto entry = FindIn<TablespaceCatalogEntry>(transaction, oid)) {
    return *entry;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                  ERR_MSG("tablespace with OID ", static_cast<int64_t>(oid),
                          " does not exist"));
}

TablespaceCatalogEntry& ClusterCatalog::Tablespace(
  duckdb::CatalogTransaction transaction, const duckdb::Identifier& name) {
  if (auto entry = _tablespaces.Get(transaction, name)) {
    return entry->Cast<TablespaceCatalogEntry>();
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
    ERR_MSG("tablespace \"", name.GetIdentifierName(), "\" does not exist"));
}

std::string ClusterCatalog::TablespaceDirectoryOf(
  duckdb::CatalogTransaction transaction, duckdb::idx_t oid) {
  if (oid == 0 || oid == pg::kPgDefaultTablespace) {
    return _layout.directory;
  }
  return Tablespace(transaction, oid).Directory();
}

std::vector<std::string> ClusterCatalog::TablespaceDirs(
  duckdb::CatalogTransaction transaction) {
  std::vector<std::string> directories;
  _tablespaces.Scan(transaction, [&](duckdb::CatalogEntry& entry) {
    if (const auto& directory =
          entry.Cast<TablespaceCatalogEntry>().Directory();
        !directory.empty()) {
      directories.push_back(directory);
    }
  });
  return directories;
}

std::shared_ptr<DatabaseDirectory> ClusterCatalog::DirectoryOf(
  duckdb::CatalogTransaction transaction,
  const duckdb::DatabaseEntry& database) {
  auto path =
    _layout.InMemory()
      ? std::string{}
      : StoreDirOf(TablespaceDirectoryOf(transaction, database.Tablespace()));
  absl::MutexLock lock{&_directories_mutex};
  auto& directory = _directories[database.oid];
  if (!directory) {
    directory = std::make_shared<DatabaseDirectory>(std::move(path));
  }
  return directory;
}

void ClusterCatalog::DropDatabaseStorage(duckdb::idx_t database) {
  {
    absl::MutexLock lock{&_directories_mutex};
    if (auto node = _directories.extract(database)) {
      node.mapped()->MarkDropped();
    }
  }
  pg::ProgressRegistry::Instance().ForgetDatabase(database);
}

void ClusterCatalog::ReplayCreate(duckdb::ClientContext& context,
                                  duckdb::unique_ptr<duckdb::CreateInfo> info) {
  const auto transaction = GetCatalogTransaction(context);
  DeclareModified(transaction, *this);
  switch (info->type) {
    case duckdb::CatalogType::ROLE_ENTRY:
      _roles.Create(transaction,
                    duckdb::make_uniq<duckdb::RoleEntry>(
                      *this, info->Cast<duckdb::CreateRoleInfo>()));
      return;
    case duckdb::CatalogType::DATABASE_ENTRY: {
      if (!info->tablespace_oid) {
        info->tablespace_oid = pg::kPgDefaultTablespace;
      }
      auto entry = duckdb::make_uniq<duckdb::DatabaseEntry>(
        *this, info->Cast<duckdb::CreateDatabaseInfo>());
      auto& database = *entry;
      _databases.Create(transaction, std::move(entry));
      AttachDatabaseCatalog(context, database,
                            DirectoryOf(transaction, database),
                            !_layout.InMemory());
      return;
    }
    case duckdb::CatalogType::TABLESPACE_ENTRY: {
      auto& tablespace = info->Cast<duckdb::CreateTablespaceInfo>();
      _tablespaces.Create(transaction,
                          duckdb::make_uniq<TablespaceCatalogEntry>(
                            *this, tablespace, tablespace.location));
      return;
    }
    case duckdb::CatalogType::REPLICATION_ORIGIN_ENTRY:
      CreateReplicationOrigin(
        transaction, info->Cast<duckdb::CreateReplicationOriginInfo>());
      return;
    default:
      BaseCatalog::ReplayCreate(context, std::move(info));
  }
}

void ClusterCatalog::ReplayDrop(duckdb::ClientContext& context,
                                duckdb::CatalogEntry& entry) {
  const auto type = entry.type;
  if (type != duckdb::CatalogType::ROLE_ENTRY &&
      type != duckdb::CatalogType::DATABASE_ENTRY &&
      type != duckdb::CatalogType::REPLICATION_ORIGIN_ENTRY &&
      type != duckdb::CatalogType::TABLESPACE_ENTRY) {
    BaseCatalog::ReplayDrop(context, entry);
    return;
  }
  const auto transaction = GetCatalogTransaction(context);
  DeclareModified(transaction, *this,
                  duckdb::DatabaseModificationType::DROP_CATALOG_ENTRY);
  const auto name = entry.name;
  Set(type).Drop(transaction, name);
  if (type == duckdb::CatalogType::DATABASE_ENTRY) {
    duckdb::DatabaseManager::Get(context).DetachDatabase(
      context, name, duckdb::OnEntryNotFound::RETURN_NULL);
  }
}

ClusterCatalog& ClusterOf(duckdb::ClientContext& context) {
  return duckdb::Catalog::GetSystemCatalog(context).Cast<ClusterCatalog>();
}

ClusterCatalog& ClusterOf(duckdb::DatabaseInstance& db) {
  return duckdb::Catalog::GetSystemCatalog(db).Cast<ClusterCatalog>();
}

ClusterCatalog& ClusterOf() {
  return ClusterOf(irs::DuckDBEngine::Instance().instance());
}

duckdb::shared_ptr<const duckdb::SecuritySnapshot> RolesOf(
  duckdb::ClientContext* context) {
  if (context && context->security.snapshot) {
    return context->security.snapshot;
  }
  auto& cluster = context ? ClusterOf(*context->db) : ClusterOf();
  auto& db = cluster.GetDatabase();
  if (auto roles = db.GetSecurity()) {
    return roles;
  }
  cluster.PublishSecurity();
  return db.GetSecurity();
}

}  // namespace sdb::catalog
