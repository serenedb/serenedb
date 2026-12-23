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

#include "catalog/catalog.h"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <iresearch/catalog/catalog_entry/database_entry.hpp>
#include <iresearch/catalog/catalog_entry/macro_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/catalog/default/default_schemas.hpp>
#include <iresearch/catalog/entry_lookup_info.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/execution/operator/persistent/physical_merge_into.hpp>
#include <iresearch/execution/operator/projection/physical_projection.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/parsed_data/alter_info.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/create_foreign_server_info.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <iresearch/parser/parsed_data/create_schema_info.hpp>
#include <iresearch/parser/parsed_data/create_subscription_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/expression_binder/index_binder.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/operator/logical_alter.hpp>
#include <iresearch/planner/operator/logical_create_table.hpp>
#include <iresearch/planner/operator/logical_delete.hpp>
#include <iresearch/planner/operator/logical_insert.hpp>
#include <iresearch/planner/operator/logical_merge_into.hpp>
#include <iresearch/planner/operator/logical_update.hpp>
#include <iresearch/planner/parsed_data/bound_create_table_info.hpp>
#include <iresearch/storage/database_size.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <utility>
#include <vector>

#include "catalog/cluster.h"
#include "catalog/entry/foreign_data_wrapper.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/job.h"
#include "catalog/entry/search_table.h"
#include "catalog/entry/system_table.h"
#include "catalog/foreign_database.h"
#include "catalog/record.h"
#include "catalog/transaction.h"
#include "connector/column_id.h"
#include "connector/duckdb_physical_search_delete.h"
#include "connector/duckdb_physical_search_insert.h"
#include "connector/duckdb_physical_search_truncate.h"
#include "connector/duckdb_physical_search_update.h"
#include "connector/duckdb_reindex_function.h"
#include "connector/duckdb_vacuum_function.h"
#include "connector/inverted_index_bind.h"
#include "connector/scan/scan_bind.h"
#include "connector/view_index_bind.h"
#include "jobs/scheduler.h"
#include "pg/catalog/engine/registry.h"
#include "pg/catalog/oids.h"
#include "pg/connection_context.h"
#include "query/config.h"
#include "query/config_variable_names.h"
#include "search/store.h"
#include "search/table_keys.h"
#include "search/writes.h"

namespace sdb::catalog {
namespace {

class BuiltinWrappers final : public duckdb::DefaultGenerator {
 public:
  explicit BuiltinWrappers(duckdb::Catalog& catalog)
    : duckdb::DefaultGenerator{catalog} {}

  std::unique_ptr<duckdb::CatalogEntry> CreateDefaultEntry(
    duckdb::CatalogTransaction, const duckdb::Identifier& name) final {
    const auto* wrapper = irs::pg::FindSystemObject(pg::kForeignDataWrappers,
                                                    name.GetIdentifierName());
    if (!wrapper) {
      return nullptr;
    }
    duckdb::CreateForeignDataWrapperInfo info;
    info.SetName(name);
    info.oid = wrapper->oid;
    info.permissions.owner = pg::kRootUser;
    return std::make_unique<ForeignDataWrapperCatalogEntry>(catalog, info);
  }

  std::vector<duckdb::Identifier> GetDefaultEntries() final {
    std::vector<duckdb::Identifier> names;
    names.reserve(pg::kForeignDataWrappers.size());
    for (const auto& wrapper : pg::kForeignDataWrappers) {
      names.emplace_back(wrapper.name);
    }
    return names;
  }
};

const SearchTableEntry& SearchTable(const duckdb::TableCatalogEntry& table) {
  if (!IsSearchTable(table)) {
    RefuseSystemCatalog(table);
  }
  return table.Cast<SearchTableEntry>();
}

duckdb::PhysicalOperator& ComputeGeneratedColumns(
  duckdb::PhysicalPlanGenerator& planner, duckdb::PhysicalOperator& rows,
  std::vector<duckdb::StoredGeneratedColumn> columns, size_t column_count,
  absl::FunctionRef<duckdb::idx_t(duckdb::PhysicalIndex)> position) {
  if (columns.empty()) {
    return rows;
  }
  std::vector<std::vector<duckdb::StoredGeneratedColumn>> steps;
  std::vector<size_t> available_at(column_count);
  for (auto& generated : columns) {
    size_t step = 0;
    for (const auto read : generated.reads) {
      step = std::max(step, available_at[read.index]);
    }
    available_at[generated.column.index] = step + 1;
    if (step == steps.size()) {
      steps.emplace_back();
    }
    steps[step].push_back(std::move(generated));
  }
  auto* result = &rows;
  for (auto& step : steps) {
    std::vector<std::unique_ptr<duckdb::Expression>> values;
    values.reserve(rows.types.size());
    for (size_t i = 0; i != rows.types.size(); ++i) {
      values.push_back(
        std::make_unique<duckdb::BoundReferenceExpression>(rows.types[i], i));
    }
    for (auto& generated : step) {
      duckdb::ExpressionIterator::VisitExpressionMutable<
        duckdb::BoundReferenceExpression>(
        generated.expression,
        [&](duckdb::BoundReferenceExpression& reference, auto&) {
          reference.IndexMutable() =
            position(duckdb::PhysicalIndex{reference.Index()});
        });
      values[position(generated.column)] = std::move(generated.expression);
    }
    auto& projection = planner.Make<duckdb::PhysicalProjection>(
      rows.types, std::move(values), rows.estimated_cardinality);
    projection.children.emplace_back(*result);
    result = &projection;
  }
  return *result;
}

bool ExactKeyType(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::VARCHAR:
      return duckdb::StringType::GetCollation(type).empty();
    case duckdb::LogicalTypeId::BOOLEAN:
    case duckdb::LogicalTypeId::TINYINT:
    case duckdb::LogicalTypeId::SMALLINT:
    case duckdb::LogicalTypeId::INTEGER:
    case duckdb::LogicalTypeId::BIGINT:
    case duckdb::LogicalTypeId::HUGEINT:
    case duckdb::LogicalTypeId::UTINYINT:
    case duckdb::LogicalTypeId::USMALLINT:
    case duckdb::LogicalTypeId::UINTEGER:
    case duckdb::LogicalTypeId::UBIGINT:
    case duckdb::LogicalTypeId::UHUGEINT:
    case duckdb::LogicalTypeId::DECIMAL:
    case duckdb::LogicalTypeId::DATE:
    case duckdb::LogicalTypeId::TIME:
    case duckdb::LogicalTypeId::TIMESTAMP_SEC:
    case duckdb::LogicalTypeId::TIMESTAMP_MS:
    case duckdb::LogicalTypeId::TIMESTAMP:
    case duckdb::LogicalTypeId::TIMESTAMP_NS:
    case duckdb::LogicalTypeId::TIMESTAMP_TZ:
    case duckdb::LogicalTypeId::UUID:
    case duckdb::LogicalTypeId::BLOB:
    case duckdb::LogicalTypeId::BIT:
    case duckdb::LogicalTypeId::ENUM:
      return true;
    default:
      return false;
  }
}

bool IsReservedSchemaName(const duckdb::Identifier& name) {
  return !duckdb::DefaultSchemaGenerator::IsDefaultSchema(name) &&
         name.GetIdentifierName().starts_with("pg_");
}

[[noreturn]] void ThrowReservedSchemaName(const duckdb::Identifier& name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_RESERVED_NAME),
    ERR_MSG("unacceptable schema name \"", name.GetIdentifierName(), "\""),
    ERR_DETAIL("The prefix \"pg_\" is reserved for system schemas."));
}

std::string_view AlterActionName(duckdb::AlterTableType type) {
  switch (type) {
    case duckdb::AlterTableType::ADD_COLUMN:
      return "ADD COLUMN";
    case duckdb::AlterTableType::REMOVE_COLUMN:
      return "DROP COLUMN";
    case duckdb::AlterTableType::ALTER_COLUMN_TYPE:
      return "ALTER COLUMN TYPE";
    case duckdb::AlterTableType::SET_DEFAULT:
      return "ALTER COLUMN SET DEFAULT";
    case duckdb::AlterTableType::SET_NOT_NULL:
      return "SET NOT NULL";
    case duckdb::AlterTableType::DROP_NOT_NULL:
      return "DROP NOT NULL";
    case duckdb::AlterTableType::ADD_CONSTRAINT:
    case duckdb::AlterTableType::FOREIGN_KEY_CONSTRAINT:
      return "ADD CONSTRAINT";
    case duckdb::AlterTableType::DROP_CONSTRAINT:
      return "DROP CONSTRAINT";
    default:
      return {};
  }
}

void RefuseViewAlter(const duckdb::AlterTableInfo& info,
                     std::string_view name) {
  switch (info.alter_table_type) {
    case duckdb::AlterTableType::RENAME_TABLE:
      return;
    case duckdb::AlterTableType::RENAME_COLUMN:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("cannot rename columns of a non-table relation"));
    case duckdb::AlterTableType::RENAME_CONSTRAINT:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("constraint \"",
                info.Cast<duckdb::RenameConstraintInfo>().old_name,
                "\" for table \"", name, "\" does not exist"));
    default:
      break;
  }
  const auto action = AlterActionName(info.alter_table_type);
  if (action.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("\"", name, "\" is not a table"),
                    ERR_DETAIL("This operation is not supported for views."));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                  ERR_MSG("ALTER action ", action,
                          " cannot be performed on relation \"", name, "\""),
                  ERR_DETAIL("This operation is not supported for views."));
}

}  // namespace

std::string SereneDBCatalog::GetDBPath() {
  return _directory ? _directory->Path() : std::string{};
}

std::string SereneDBCatalog::StoragePath(duckdb::CatalogTransaction transaction,
                                         const duckdb::CatalogEntry& entry,
                                         duckdb::idx_t tablespace) {
  if (tablespace == 0 || InMemory()) {
    return _directory->Path();
  }
  if (_foreign) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(
        "cannot attach \"", GetName().GetIdentifierName(), "\" read-only: ",
        entry.type == duckdb::CatalogType::TABLE_ENTRY ? "table"
                                                       : "inverted index",
        " \"", entry.name.GetIdentifierName(), "\" is placed in a tablespace"));
  }
  auto& context = transaction.GetContext();
  auto& cluster = ClusterOf(context);
  return StoreDirOf(cluster.TablespaceDirectoryOf(
    cluster.GetCatalogTransaction(context), tablespace));
}

void SereneDBCatalog::Place(
  duckdb::CatalogTransaction transaction, duckdb::CreateInfo& info,
  duckdb::optional_ptr<const duckdb::CatalogEntry> indexed) {
  if (info.oid == 0 && transaction.HasContext()) {
    auto& context = transaction.GetContext();
    auto tablespace = PlacementTablespace(context, info, indexed);
    info.tablespace_oid = tablespace ? tablespace->oid : 0;
    if (tablespace) {
      info.dependencies.AddDependency(*tablespace);
    }
    if (!InMemory()) {
      auto& cluster = ClusterOf(context);
      const auto at = cluster.GetCatalogTransaction(context);
      auto placed = indexed && indexed->type == duckdb::CatalogType::TABLE_ENTRY
                      ? indexed->Cast<SearchTableEntry>().Tablespace()
                      : info.tablespace_oid;
      if (placed == 0) {
        placed = OwnTablespace(context, at);
      }
      const auto location = cluster.TablespaceDirectoryOf(at, placed);
      RequireStoreDir(StoreDirOf(location));
      if (placed != pg::kPgDefaultTablespace &&
          !duckdb::Path::IsRemote(location)) {
        ClaimLocation(location);
      }
    }
  }
  info.tablespace = {};
}

duckdb::idx_t SereneDBCatalog::OwnTablespace(duckdb::ClientContext& context,
                                             duckdb::CatalogTransaction at) {
  if (const auto database =
        ClusterOf(context).LookupOid(at, GetAttached().oid)) {
    return database->Cast<duckdb::DatabaseEntry>().Tablespace();
  }
  return pg::kPgDefaultTablespace;
}

duckdb::optional_ptr<duckdb::CatalogEntry> SereneDBCatalog::PlacementTablespace(
  duckdb::ClientContext& context, const duckdb::CreateInfo& info,
  duckdb::optional_ptr<const duckdb::CatalogEntry> indexed) {
  auto& cluster = ClusterOf(context);
  const auto at = cluster.GetCatalogTransaction(context);
  const bool named = !info.tablespace.empty();
  duckdb::optional_ptr<duckdb::CatalogEntry> tablespace;
  if (named) {
    tablespace = &cluster.Tablespace(at, info.tablespace);
  } else if (const auto name = ConnectionContext::Get(context)
                                 .Get(kDefaultTablespaceSetting)
                                 .value_or("");
             !name.empty()) {
    tablespace = cluster.Set(duckdb::CatalogType::TABLESPACE_ENTRY)
                   .Get(at, duckdb::Identifier{name});
  }
  if (!tablespace) {
    return nullptr;
  }
  std::string_view refusal;
  if (indexed && indexed->type == duckdb::CatalogType::TABLE_ENTRY) {
    refusal =
      "an index on a table is stored with the table and cannot be placed in a "
      "tablespace";
  }
  if (InMemory()) {
    refusal = "temporary objects cannot be placed in a tablespace";
  }
  if (!refusal.empty()) {
    if (!named) {
      return nullptr;
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG(refusal));
  }
  if (tablespace->oid == pg::kPgGlobalTablespace) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("only shared relations can be placed in pg_global tablespace"));
  }
  if (tablespace->oid == OwnTablespace(context, at)) {
    return nullptr;
  }
  return tablespace;
}

void SereneDBCatalog::LogSequenceValue(const duckdb::SequenceValue& value) {
  if (auto* log = Transactions::Get().GetLog()) {
    log->Append(SequenceRecord(*this, value));
  }
}

void SereneDBCatalog::Initialize(bool) {
  _wrappers.SetDefaults(std::make_unique<BuiltinWrappers>(*this));
  auto data = duckdb::CatalogTransaction::GetSystemTransaction(GetDatabase());
  duckdb::CreateSchemaInfo info;
  info.SetQualifiedName(
    duckdb::QualifiedName({*GetDefaultSchema()}, duckdb::Identifier()));
  info.on_conflict = duckdb::OnCreateConflict::IGNORE_ON_CONFLICT;
  info.permissions = GetAttached().IsTemporary()
                       ? pg::SchemaPermissions()
                       : pg::PublicSchemaPermissions();
  info.oid = GetAttached().IsTemporary()
               ? duckdb::DatabaseManager::Get(GetDatabase()).NextOid()
               : irs::pg::kPgPublicSchema;
  BaseCatalog::CreateSchema(data, info);
  MountSystemSchemas(*this);
}

void SereneDBCatalog::FinalizeLoad(
  duckdb::optional_ptr<duckdb::ClientContext> context) {
  if (_foreign) {
    SDB_ASSERT(context);
    ReplayForeignDatabase(*context, *this, *_foreign);
  }
}

void SereneDBCatalog::OnDetach(duckdb::ClientContext& context) {
  _detached.store(true, std::memory_order_release);
  if (IsTemporaryCatalog()) {
    ForEachJob(*this, [](JobCatalogEntry& job) { job.OnDrop(); });
  }
  if (!_foreign) {
    std::vector<duckdb::Identifier> servers;
    _servers.ScanCommitted(
      [&](duckdb::CatalogEntry& entry) { servers.push_back(entry.name); });
    for (const auto& server : servers) {
      duckdb::DatabaseManager::Get(context).DetachDatabase(
        context, server, duckdb::OnEntryNotFound::RETURN_NULL);
    }
  }
  BaseCatalog::OnDetach(context);
}

EntrySet* SereneDBCatalog::FindSet(duckdb::CatalogType type) {
  switch (type) {
    case duckdb::CatalogType::FOREIGN_SERVER_ENTRY:
      return &_servers;
    case duckdb::CatalogType::SUBSCRIPTION_ENTRY:
      return &_subscriptions;
    case duckdb::CatalogType::FOREIGN_DATA_WRAPPER_ENTRY:
      return &_wrappers;
    default:
      return BaseCatalog::FindSet(type);
  }
}

void SereneDBCatalog::ScanEntries(
  duckdb::CatalogTransaction transaction,
  absl::FunctionRef<void(duckdb::CatalogEntry&)> callback) {
  Set(duckdb::CatalogType::SCHEMA_ENTRY)
    .Scan(transaction, [&](duckdb::CatalogEntry& schema) {
      callback(schema);
      schema.Cast<Schema>().ScanTree(transaction, callback);
    });
  _servers.Scan(transaction, callback);
  _subscriptions.Scan(transaction, callback);
  _wrappers.Scan(transaction, callback);
}

duckdb::optional_ptr<duckdb::CatalogEntry> SereneDBCatalog::CreateForeignServer(
  duckdb::CatalogTransaction transaction,
  duckdb::CreateForeignServerInfo& info) {
  auto result = AddTo(_servers, transaction,
                      std::make_unique<ForeignServerCatalogEntry>(*this, info),
                      info.on_conflict);
  if (result) {
    result->Cast<ForeignServerCatalogEntry>().Attach(transaction.GetContext());
  }
  return result;
}

void SereneDBCatalog::DropForeignServer(duckdb::CatalogTransaction transaction,
                                        duckdb::DropInfo& info) {
  DropFrom(_servers, transaction, duckdb::CatalogType::FOREIGN_SERVER_ENTRY,
           info);
}

void SereneDBCatalog::ReplayCreate(duckdb::ClientContext& context,
                                   std::unique_ptr<duckdb::CreateInfo> info) {
  switch (info->type) {
    case duckdb::CatalogType::FOREIGN_SERVER_ENTRY:
      AddTo(_servers, GetCatalogTransaction(context),
            std::make_unique<ForeignServerCatalogEntry>(
              *this, info->Cast<duckdb::CreateForeignServerInfo>()),
            info->on_conflict);
      return;
    case duckdb::CatalogType::SUBSCRIPTION_ENTRY:
      AddTo(_subscriptions, GetCatalogTransaction(context),
            std::make_unique<SubscriptionCatalogEntry>(
              *this, info->Cast<duckdb::CreateSubscriptionInfo>()),
            info->on_conflict);
      return;
    default:
      BaseCatalog::ReplayCreate(context, std::move(info));
  }
}

void SereneDBCatalog::ReplayDrop(duckdb::ClientContext& context,
                                 duckdb::CatalogEntry& entry) {
  const auto type = entry.type;
  if (type != duckdb::CatalogType::FOREIGN_SERVER_ENTRY &&
      type != duckdb::CatalogType::SUBSCRIPTION_ENTRY) {
    BaseCatalog::ReplayDrop(context, entry);
    return;
  }
  const auto transaction = GetCatalogTransaction(context);
  DeclareModified(transaction, *this,
                  duckdb::DatabaseModificationType::DROP_CATALOG_ENTRY);
  Set(type).Drop(transaction, entry.name);
}

void SereneDBCatalog::DropSchemaEntry(
  duckdb::CatalogTransaction transaction,
  const duckdb::SchemaCatalogEntry& schema) {
  BaseCatalog::DropSchemaEntry(transaction, schema);
  auto& context = transaction.GetContext();
  auto& cluster = ClusterOf(context);
  const auto cluster_transaction = cluster.GetCatalogTransaction(context);
  const auto database = cluster.Set(duckdb::CatalogType::DATABASE_ENTRY)
                          .Get(cluster_transaction, GetName());
  if (!database) {
    return;
  }
  std::vector<std::unique_ptr<duckdb::AlterPermissionsInfo>> revokes;
  for (const auto& row :
       database->Cast<duckdb::DatabaseEntry>().DefaultAcls()) {
    if (row.scope != schema.oid) {
      continue;
    }
    for (const auto& item : row.acl) {
      auto& revoke =
        *revokes.emplace_back(std::make_unique<duckdb::AlterPermissionsInfo>(
          duckdb::CatalogType::DATABASE_ENTRY,
          duckdb::QualifiedName{cluster.GetName(), duckdb::Identifier{},
                                database->name}));
      revoke.default_objtype = row.objtype;
      revoke.target_role = row.role;
      revoke.default_scope = row.scope;
      revoke.grantee_id = item.grantee;
      revoke.privileges = duckdb::ObjectKindOf(row.objtype).privileges;
      revoke.revoke = true;
      revoke.cascade = true;
    }
  }
  for (auto& revoke : revokes) {
    cluster.Alter(cluster_transaction, *revoke);
  }
}

duckdb::optional_ptr<duckdb::CatalogEntry> SereneDBCatalog::CreateSchema(
  duckdb::CatalogTransaction transaction, duckdb::CreateSchemaInfo& info) {
  if (!info.internal && IsReservedSchemaName(info.SchemaName())) {
    ThrowReservedSchemaName(info.SchemaName());
  }
  SDB_IF_FAILURE("unable_to_create") {
    THROW_SQL_ERROR(ERR_MSG("internal error"));
  }
  return BaseCatalog::CreateSchema(transaction, info);
}

void SereneDBCatalog::Alter(duckdb::CatalogTransaction transaction,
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
    case duckdb::AlterType::ALTER_TABLE:
    case duckdb::AlterType::ALTER_INDEX:
      if (transaction.HasContext()) {
        RefuseUnsupportedAlter(transaction.GetContext(), info);
      }
      break;
    default:
      break;
  }
  if (const auto new_name = info.GetNewName();
      new_name && info.GetCatalogType() == duckdb::CatalogType::SCHEMA_ENTRY &&
      IsReservedSchemaName(*new_name)) {
    ThrowReservedSchemaName(*new_name);
  }
  switch (info.GetCatalogType()) {
    case duckdb::CatalogType::SUBSCRIPTION_ENTRY:
      AlterSubscription(transaction, info);
      return;
    case duckdb::CatalogType::FOREIGN_DATA_WRAPPER_ENTRY:
      AlterIn(_wrappers, transaction, info);
      return;
    case duckdb::CatalogType::FOREIGN_SERVER_ENTRY:
      AlterForeignServer(transaction, info);
      return;
    default:
      BaseCatalog::Alter(transaction, info);
  }
}

void SereneDBCatalog::AlterForeignServer(duckdb::CatalogTransaction transaction,
                                         duckdb::AlterInfo& info) {
  const auto [server, altered] = AlterIn(_servers, transaction, info);
  if (altered && info.bind_mode == duckdb::AlterBindMode::BIND_ON_ALTER) {
    altered->Cast<ForeignServerCatalogEntry>().FollowOwner(
      transaction.GetContext(), server->permissions.owner);
  }
}

void SereneDBCatalog::ScanOwned(
  duckdb::CatalogTransaction transaction,
  const std::function<void(duckdb::CatalogEntry&)>& callback) {
  ScanEntries(transaction, [&](duckdb::CatalogEntry& entry) {
    const auto container = duckdb::ObjectKindOf(entry.type).container;
    if (entry.internal ||
        (container != duckdb::ObjectContainer::DATABASE &&
         container != duckdb::ObjectContainer::SCHEMA) ||
        (entry.type == duckdb::CatalogType::SEQUENCE_ENTRY &&
         OwnerOf(transaction, entry))) {
      return;
    }
    callback(entry);
  });
}

void SereneDBCatalog::ReassignOwned(duckdb::CatalogTransaction transaction,
                                    const duckdb::AlterOwnedInfo& info) {
  for (const auto& object : info.objects) {
    if (duckdb::ObjectKindOf(object.type).container ==
        duckdb::ObjectContainer::CLUSTER) {
      continue;
    }
    duckdb::AlterPermissionsInfo alter{
      object.type == duckdb::CatalogType::VIEW_ENTRY
        ? duckdb::CatalogType::TABLE_ENTRY
        : object.type,
      object.name};
    alter.new_owner = info.new_owner;
    alter.new_owner_id = info.new_owner_id;
    alter.overload_oid = object.overload_oid;
    Alter(transaction, alter);
  }
  auto& cluster = ClusterOf(transaction.GetContext());
  cluster.ReassignOwned(cluster.GetCatalogTransaction(transaction.GetContext()),
                        info);
}

void SereneDBCatalog::DropOwned(duckdb::CatalogTransaction transaction,
                                const duckdb::AlterOwnedInfo& info) {
  auto& context = transaction.GetContext();
  const auto dropped = [&](duckdb::idx_t owner) {
    return absl::c_linear_search(info.role_ids, owner);
  };
  std::vector<std::unique_ptr<duckdb::AlterPermissionsInfo>> revokes;
  duckdb::catalog_entry_vector_t entries;
  std::vector<duckdb::DropInfo> overload_drops;
  ScanOwned(transaction, [&](duckdb::CatalogEntry& entry) {
    const auto name = [&] {
      return duckdb::QualifiedName::FromCatalogSchema(
        GetName(), duckdb::GetSchemaPath(transaction, entry), entry.name);
    };
    const auto revoke = [&](duckdb::idx_t role, duckdb::idx_t overload,
                            const duckdb::Permissions& permissions) {
      auto& alter =
        *revokes.emplace_back(std::make_unique<duckdb::AlterPermissionsInfo>(
          entry.type == duckdb::CatalogType::VIEW_ENTRY
            ? duckdb::CatalogType::TABLE_ENTRY
            : entry.type,
          name()));
      alter.privileges =
        duckdb::ObjectKindOf(duckdb::ObjectKindOf(entry.type).acl_class)
          .privileges;
      alter.revoke = true;
      alter.cascade = true;
      alter.grantee_id = role;
      alter.grantors = info.grantors;
      alter.best_grantor = true;
      alter.overload_oid = overload;
      duckdb::RecordInheritance(context, alter, permissions, entry,
                                GetName().GetIdentifierName());
    };
    if (entry.type != duckdb::CatalogType::MACRO_ENTRY &&
        entry.type != duckdb::CatalogType::TABLE_MACRO_ENTRY) {
      if (dropped(entry.permissions.owner)) {
        if (!duckdb::ObjectKindOf(entry.type).shared) {
          entries.push_back(entry);
        }
        return;
      }
      for (const auto role : info.role_ids) {
        if (duckdb::AnyRoleReference(
              entry, [&](const duckdb::RoleReference& reference) {
                return reference.role == role;
              })) {
          revoke(role, 0, entry.permissions);
        }
      }
      return;
    }
    const auto& macro = entry.Cast<duckdb::MacroCatalogEntry>();
    if (absl::c_all_of(macro.macros, [&](const auto& overload) {
          return dropped(macro.OverloadPermissions(*overload).owner);
        })) {
      entries.push_back(entry);
      return;
    }
    for (const auto& overload : macro.macros) {
      const auto& permissions = macro.OverloadPermissions(*overload);
      if (!dropped(permissions.owner)) {
        for (const auto role : info.role_ids) {
          if (absl::c_any_of(permissions.acl, [&](const duckdb::AclItem& item) {
                return item.grantee == role;
              })) {
            revoke(role, macro.OverloadOid(*overload), permissions);
          }
        }
        continue;
      }
      auto& drop = overload_drops.emplace_back();
      drop.type = entry.type;
      drop.SetQualifiedName(name());
      drop.has_func_args = true;
      drop.overload_oid = macro.OverloadOid(*overload);
      drop.if_not_found = duckdb::OnEntryNotFound::RETURN_NULL;
    }
  });
  for (auto& revoke : revokes) {
    Alter(transaction, *revoke);
  }
  auto& cluster = ClusterOf(context);
  const auto cluster_transaction = cluster.GetCatalogTransaction(context);
  if (const auto database = cluster.Set(duckdb::CatalogType::DATABASE_ENTRY)
                              .Get(cluster_transaction, GetName());
      database && !database->internal) {
    for (const auto role : info.role_ids) {
      if (absl::c_none_of(database->Cast<duckdb::DatabaseEntry>().DefaultAcls(),
                          [&](const duckdb::DefaultAcl& row) {
                            return row.role == role ||
                                   absl::c_any_of(
                                     row.acl, [&](const duckdb::AclItem& item) {
                                       return item.grantee == role;
                                     });
                          })) {
        continue;
      }
      duckdb::AlterPermissionsInfo alter{
        duckdb::CatalogType::DATABASE_ENTRY,
        duckdb::QualifiedName{cluster.GetName(), duckdb::Identifier{},
                              database->name}};
      alter.drop_owned_role_id = role;
      cluster.Alter(cluster_transaction, alter);
    }
  }
  cluster.DropOwned(cluster_transaction, info);
  if (!info.cascade) {
    RefuseDroppingTogether(transaction, entries);
  }
  std::vector<duckdb::DropInfo> drops;
  for (auto& entry : DropOrder(transaction, entries)) {
    auto& drop = drops.emplace_back();
    drop.type = entry.get().type;
    drop.SetQualifiedName(duckdb::QualifiedName::FromCatalogSchema(
      GetName(), duckdb::GetSchemaPath(transaction, entry.get()),
      entry.get().name));
    drop.cascade = true;
    drop.if_not_found = duckdb::OnEntryNotFound::RETURN_NULL;
  }
  for (auto& drop : drops) {
    DropEntry(context, drop);
  }
  for (auto& drop : overload_drops) {
    DropEntry(context, drop);
  }
}

void SereneDBCatalog::RefuseUnsupportedAlter(duckdb::ClientContext& context,
                                             duckdb::AlterInfo& info) {
  duckdb::CatalogEntryRetriever retriever{context};
  const duckdb::EntryLookupInfo lookup_info{info.GetCatalogType(),
                                            info.GetQualifiedName()};
  const auto lookup =
    LookupEntry(retriever, lookup_info, duckdb::OnEntryNotFound::RETURN_NULL);
  if (!lookup.Found()) {
    return;
  }
  const auto& name = lookup.entry->name.GetIdentifierName();
  if (info.type == duckdb::AlterType::ALTER_INDEX) {
    if (!info.GetNewName() &&
        !dynamic_cast<const InvertedIndexEntry*>(lookup.entry.get())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("\"", name, "\" is not an inverted index"));
    }
    return;
  }
  if (lookup.entry->type == duckdb::CatalogType::VIEW_ENTRY) {
    RefuseViewAlter(info.Cast<duckdb::AlterTableInfo>(), name);
  }
}

std::unique_ptr<duckdb::CatalogEntry> SereneDBCatalog::MakeTable(
  duckdb::CatalogTransaction transaction, Schema& schema,
  duckdb::BoundCreateTableInfo& info) {
  SDB_IF_FAILURE("unable_to_create") {
    THROW_SQL_ERROR(ERR_MSG("internal error"));
  }
  Place(transaction, info.Base(), nullptr);
  auto entry =
    std::make_unique<SearchTableEntry>(*this, schema, info, transaction);
  if (info.Base().oid == 0) {
    entry->Storage()->StartTasks();
  }
  return entry;
}

std::unique_ptr<duckdb::CatalogEntry> SereneDBCatalog::MakeIndex(
  duckdb::CatalogTransaction transaction, Schema& schema,
  duckdb::CreateIndexInfo& info, duckdb::CatalogEntry& relation) {
  if (info.index_type != kInvertedIndexTypeName) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("access method \"", info.index_type,
                            "\" is not supported: only inverted indexes are"));
  }
  duckdb::optional_ptr<duckdb::TableCatalogEntry> table;
  if (relation.type == duckdb::CatalogType::TABLE_ENTRY) {
    table = &relation.Cast<duckdb::TableCatalogEntry>();
  }
  Place(transaction, info, relation);
  auto entry = std::make_unique<InvertedIndexEntry>(*this, schema, info, table);
  if (info.oid == 0) {
    return entry;
  }
  if (const auto& store = entry->SearchStore()) {
    store->MergeIndexConfig(entry->oid, entry->Config());
  } else {
    entry->AdoptStorage(std::make_shared<search::Store>(
      _directory, StoragePath(transaction, *entry, entry->Tablespace()),
      InMemory(), GetAttached().IsReadOnly(), GetOid(), entry->oid,
      ResolveSettings(entry->options), entry->Config()->top_k_scorer, false));
  }
  return entry;
}

duckdb::PhysicalOperator& SereneDBCatalog::PlanInsert(
  duckdb::ClientContext& context, duckdb::PhysicalPlanGenerator& planner,
  duckdb::LogicalInsert& op,
  duckdb::optional_ptr<duckdb::PhysicalOperator> plan) {
  SDB_ASSERT(plan);
  const auto& table = SearchTable(op.table);
  auto& rows = ComputeGeneratedColumns(
    planner, *plan, std::move(op.generated_columns),
    table.GetColumns().PhysicalColumnCount(),
    [](duckdb::PhysicalIndex column) { return column.index; });
  if (op.action_type == duckdb::OnConflictAction::THROW) {
    auto& insert = planner.Make<connector::SereneDBSearchInsert>(
      table, std::move(op.bound_constraints), op.types,
      op.estimated_cardinality, op.return_chunk);
    insert.children.emplace_back(rows);
    connector::ShareScanPayloads(rows);
    return insert;
  }
  std::vector<connector::ColumnId> target;
  for (const auto& column : table.GetColumns().Physical()) {
    if (op.on_conflict_filter.contains(column.Physical().index)) {
      target.push_back(connector::TableColumnId(column));
    }
  }
  const bool replace = op.action_type == duckdb::OnConflictAction::REPLACE;
  const bool in_place = replace && op.replace_in_place;
  std::vector<connector::ReplacedColumn> patched;
  if (in_place) {
    patched.reserve(op.set_columns.size());
    for (const auto index : op.set_columns) {
      const auto& column = table.GetColumns().GetColumn(index);
      patched.push_back({
        .field = connector::TableColumnId(column),
        .type = column.Type(),
        .input = index.index,
      });
    }
  }
  auto& upsert = planner.Make<connector::SereneDBSearchUpsert>(
    table, std::move(op.bound_constraints), op.types, op.estimated_cardinality,
    op.return_chunk, replace, in_place, std::move(target), std::move(patched),
    op.set_columns);
  upsert.children.emplace_back(rows);
  return upsert;
}

duckdb::ConflictReplace SereneDBCatalog::GetConflictReplace(
  duckdb::ClientContext& context, duckdb::TableCatalogEntry& table,
  const irs::containers::NodeHashSet<duckdb::column_t>& key,
  const std::vector<duckdb::PhysicalIndex>& columns) {
  const auto& definitions = table.GetColumns();
  return {
    .in_place = !SDB_FAILURE_ARMED("force_update_to_del_and_insert") &&
                SearchTable(table).PatchesColumns(columns),
    .exact_key = absl::c_all_of(
      key,
      [&](duckdb::column_t index) {
        return ExactKeyType(
          definitions.GetColumn(duckdb::PhysicalIndex{index}).Type());
      }),
  };
}

duckdb::PhysicalOperator& SereneDBCatalog::PlanDelete(
  duckdb::ClientContext&, duckdb::PhysicalPlanGenerator& planner,
  duckdb::LogicalDelete& op, duckdb::PhysicalOperator& plan) {
  const auto& entry = SearchTable(op.table);
  if (op.is_truncate) {
    return planner.Make<connector::SereneDBSearchTruncate>(
      entry, op.estimated_cardinality);
  }
  auto& del = planner.Make<connector::SereneDBSearchDelete>(
    entry, std::move(op.expressions), op.types, op.estimated_cardinality,
    op.return_chunk, std::move(op.return_columns), op.returning_virtual_columns,
    op.row_id_handling);
  del.children.emplace_back(plan);
  return del;
}

duckdb::PhysicalOperator& SereneDBCatalog::PlanCreateTableAs(
  duckdb::ClientContext&, duckdb::PhysicalPlanGenerator& planner,
  duckdb::LogicalCreateTable& op, duckdb::PhysicalOperator& plan) {
  auto& insert = planner.Make<connector::SereneDBSearchInsert>(
    std::move(op.info), op.estimated_cardinality);
  insert.children.emplace_back(plan);
  connector::ShareScanPayloads(plan);
  return insert;
}

duckdb::PhysicalOperator& SereneDBCatalog::PlanUpdate(
  duckdb::ClientContext&, duckdb::PhysicalPlanGenerator& planner,
  duckdb::LogicalUpdate& op, duckdb::PhysicalOperator& plan) {
  const auto& table = SearchTable(op.table);
  std::erase_if(op.generated_columns,
                [&](const duckdb::StoredGeneratedColumn& generated) {
                  return !op.Assigns(generated.column);
                });
  auto* rows = &plan;
  if (!op.generated_columns.empty()) {
    std::vector<duckdb::idx_t> positions(
      table.GetColumns().PhysicalColumnCount(),
      duckdb::DConstants::INVALID_INDEX);
    for (size_t i = 0; i != op.columns.size(); ++i) {
      positions[op.columns[i].index] =
        op.expressions[i]->Cast<duckdb::BoundReferenceExpression>().Index();
    }
    rows = &ComputeGeneratedColumns(
      planner, plan, std::move(op.generated_columns), positions.size(),
      [&](duckdb::PhysicalIndex column) { return positions[column.index]; });
  }
  auto& update = planner.Make<connector::SereneDBSearchUpdate>(
    table, op.columns, std::move(op.expressions),
    std::move(op.bound_constraints), op.types, op.estimated_cardinality,
    op.return_chunk, op.capture_old_rows, std::move(op.old_row_columns),
    op.row_id_handling, !op.update_is_del_and_insert, op.update_column_count);
  update.children.emplace_back(*rows);
  connector::ShareScanPayloads(*rows);
  return update;
}

duckdb::PhysicalOperator& SereneDBCatalog::PlanMergeInto(
  duckdb::ClientContext& context, duckdb::PhysicalPlanGenerator& planner,
  duckdb::LogicalMergeInto& op, duckdb::PhysicalOperator& plan) {
  auto& merge = duckdb::Catalog::PlanMergeInto(context, planner, op, plan)
                  .Cast<duckdb::PhysicalMergeInto>();
  for (const auto& action : merge.actions) {
    if (action->action_type == duckdb::MergeActionType::MERGE_INSERT) {
      action->op->Cast<connector::SereneDBSearchInsert>().MarkMergeInsert(
        action->on_conflict_update ? search::KeyConflict::UpsertUpdate
                                   : search::KeyConflict::Upsert);
    }
  }
  return merge;
}

void SereneDBCatalog::BindIndexDefinition(duckdb::Binder& binder,
                                          duckdb::CreateStatement& stmt,
                                          duckdb::CatalogEntry& table) {
  auto& info = stmt.info->Cast<duckdb::CreateIndexInfo>();
  if (info.index_type == "ART" ||
      absl::EqualsIgnoreCase(info.index_type, "btree")) {
    info.index_type = kInvertedIndexTypeName;
  }
  if (info.on_conflict == duckdb::OnCreateConflict::ERROR_ON_CONFLICT) {
    if (const auto holder =
          table.ParentSchema(binder.context)
            .Cast<Schema>()
            .NamespaceEntry(GetCatalogTransaction(binder.context),
                            duckdb::CatalogType::INDEX_ENTRY,
                            info.GetIndexName())) {
      ThrowEntryExists(holder->type, info.GetIndexName());
    }
  }
  const bool inverted = info.index_type == kInvertedIndexTypeName;
  const auto names = connector::SortedOptionNames(info.options);
  for (const auto name : names) {
    if (!inverted || !IsKnownInvertedIndexOption(name)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("unrecognized parameter \"", name, "\""));
    }
  }
  const bool search_table = IsSearchTable(table);
  if (search_table) {
    for (const auto name : names) {
      RequireSearchTableIndexOption(name);
    }
  }
  for (auto* expressions : {&info.expressions, &info.parsed_expressions}) {
    for (auto& expression : *expressions) {
      binder.QualifyUserFunctions(table.ParentCatalog(), *expression);
    }
  }
  if (info.where_clause) {
    binder.QualifyUserFunctions(table.ParentCatalog(), *info.where_clause);
  }
  if (info.where_clause) {
    duckdb::IndexBinder where_binder(binder, binder.context);
    auto where_copy = info.where_clause->Copy();
    auto where = where_binder.Bind(where_copy);
    if (where->IsFoldable() && where->IsConsistent()) {
      const auto value = duckdb::ExpressionExecutor::EvaluateScalar(
        binder.context,
        *duckdb::BoundCastExpression::AddCastToType(
          binder.context, std::move(where), duckdb::LogicalType::BOOLEAN));
      if (value.IsNull()) {
        info.where_clause = duckdb::ConstantExpression::Null();
      } else if (value.GetValue<bool>()) {
        info.where_clause = nullptr;
      } else {
        info.where_clause = duckdb::ConstantExpression::Boolean(false);
      }
    } else if (const auto& type = where->GetReturnType();
               type != duckdb::LogicalType::BOOLEAN &&
               type.id() != duckdb::LogicalTypeId::SQLNULL) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("argument of WHERE must be type boolean, not type ",
                type.ToString()));
    }
  }
  if (inverted) {
    BindInvertedIndexOptions(binder.context, info.options,
                             table.type == duckdb::CatalogType::VIEW_ENTRY,
                             search_table);
  }
  for (size_t i = 0; i < info.column_opclasses.size(); ++i) {
    if (info.column_opclasses[i].empty() || info.column_opclass_options[i]) {
      continue;
    }
    auto entry = connector::ResolveOpclassTokenizer(
      binder.context, table.ParentSchema(binder.context),
      info.column_opclasses[i]);
    if (entry && &entry->ParentCatalog() == this) {
      info.dependencies.AddDependency(*entry);
    }
  }
}

std::unique_ptr<duckdb::LogicalOperator> SereneDBCatalog::BindCreateIndex(
  duckdb::Binder& binder, duckdb::CreateStatement& stmt,
  duckdb::TableCatalogEntry& table,
  std::unique_ptr<duckdb::LogicalOperator> plan) {
  if (table.internal || !IsSearchTable(table)) {
    RefuseSystemCatalog(table);
  }
  const bool plain = stmt.info->Cast<duckdb::CreateIndexInfo>().index_type !=
                     kInvertedIndexTypeName;
  BindIndexDefinition(binder, stmt, table);
  return connector::BindCreateIndexOnSearchTable(
    binder, stmt, table.Cast<SearchTableEntry>(), std::move(plan), plain);
}

std::unique_ptr<duckdb::LogicalOperator> SereneDBCatalog::BindCreateViewIndex(
  duckdb::Binder& binder, duckdb::CreateStatement& stmt,
  duckdb::ViewCatalogEntry& view,
  std::unique_ptr<duckdb::LogicalOperator> plan) {
  if (view.internal) {
    RefuseSystemCatalog(view);
  }
  if (stmt.info->Cast<duckdb::CreateIndexInfo>().constraint_type ==
      duckdb::IndexConstraintType::UNIQUE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("unique indexes on views are not supported"));
  }
  BindIndexDefinition(binder, stmt, view);
  return connector::BindCreateIndexOnView(binder, stmt, view, std::move(plan));
}

std::unique_ptr<duckdb::LogicalOperator> SereneDBCatalog::BindAlterAddIndex(
  duckdb::Binder&, duckdb::TableCatalogEntry&,
  std::unique_ptr<duckdb::LogicalOperator>,
  std::unique_ptr<duckdb::CreateIndexInfo>,
  std::unique_ptr<duckdb::AlterTableInfo> alter_info) {
  return std::make_unique<duckdb::LogicalAlter>(
    std::unique_ptr<duckdb::AlterInfo>{std::move(alter_info)});
}

duckdb::ErrorData SereneDBCatalog::SupportsCreateTable(
  duckdb::BoundCreateTableInfo& info) {
  if (!info.Base().partition_keys.empty()) {
    return duckdb::ErrorData{
      duckdb::NotImplementedException("PARTITIONED BY is not supported")};
  }
  for (const auto name : connector::SortedOptionNames(info.Base().options)) {
    if (!absl::c_contains(kSearchTableOptions, name)) {
      return duckdb::ErrorData{duckdb::BinderException(
        "unrecognized parameter \"%s\"", std::string{name})};
    }
  }
  return {};
}

void SereneDBCatalog::VerifyColumnCompression(
  duckdb::ClientContext&, const duckdb::CreateTableInfo&,
  const duckdb::ColumnDefinition& column,
  const duckdb::LogicalType& type) const {
  const auto compression = column.CompressionType();
  CheckColumnCodec(column.Name().GetIdentifierName(), compression,
                   duckdb::CompressionTypeToString(compression),
                   column.CompressionLevel(), type);
}

std::shared_ptr<const CatalogSnapshot> CatalogSnapshots::Get(
  duckdb::ClientContext& context, EntrySet& set) {
  const auto& session = SessionOf(context, _catalog);
  const auto version = session.Snapshot();
  const auto cache = !session.HasChanges();
  const auto collect = [&] {
    auto snapshot = std::make_shared<CatalogSnapshot>();
    set.Scan(_catalog.GetCatalogTransaction(context),
             [&](duckdb::CatalogEntry& entry) {
               snapshot->entries.emplace_back(&entry);
             });
    return snapshot;
  };
  if (!cache) {
    return collect();
  }
  {
    absl::ReaderMutexLock lock{&_mutex};
    if (_version == version) {
      if (const auto it = _snapshots.find(&set); it != _snapshots.end()) {
        return it->second;
      }
    }
  }
  auto snapshot = collect();
  absl::MutexLock lock{&_mutex};
  if (_version > version) {
    return snapshot;
  }
  if (_version < version) {
    _snapshots.clear();
    _version = version;
  }
  return _snapshots.try_emplace(&set, std::move(snapshot)).first->second;
}

std::vector<std::shared_ptr<duckdb::AttachedDatabase>> SereneDBDatabases(
  duckdb::DatabaseManager& manager) {
  auto databases = manager.GetDatabases();
  std::erase_if(databases, [](const auto& db) {
    return !IsSereneDB(db->GetCatalog()) || db->IsReadOnly();
  });
  return databases;
}

void ForEachSearchStorage(
  SereneDBCatalog& catalog, absl::FunctionRef<void(SearchTableEntry&)> table,
  std::optional<absl::FunctionRef<void(InvertedIndexEntry&)>> index) {
  catalog.ScanSchemas([&](Schema& schema) {
    schema.Scan(duckdb::CatalogType::TABLE_ENTRY,
                [&](duckdb::CatalogEntry& entry) {
                  if (IsSearchTable(entry)) {
                    table(entry.Cast<SearchTableEntry>());
                  }
                });
    if (!index) {
      return;
    }
    schema.Scan(
      duckdb::CatalogType::INDEX_ENTRY, [&](duckdb::CatalogEntry& entry) {
        if (auto* inverted = dynamic_cast<InvertedIndexEntry*>(&entry);
            inverted && inverted->Storage()) {
          (*index)(*inverted);
        }
      });
  });
}

void SereneDBCatalog::Vacuum(
  duckdb::ClientContext& context, const duckdb::VacuumOptions& options,
  duckdb::optional_ptr<duckdb::CatalogEntry> target) {
  connector::Vacuum(context, *this, options, target);
}

void SereneDBCatalog::Reindex(duckdb::ClientContext& context,
                              const duckdb::QualifiedName& index) {
  connector::Reindex(context, *this, index);
}

void SereneDBCatalog::ExecuteJob(duckdb::ClientContext& context,
                                 duckdb::CatalogEntry& job) {
  auto* scheduler = JobScheduler::Instance();
  if (!scheduler) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Jobs run only in the server"));
  }
  scheduler->Execute(context, job.Cast<JobCatalogEntry>());
}

duckdb::DatabaseSize SereneDBCatalog::GetDatabaseSize(
  duckdb::ClientContext& context) {
  duckdb::DatabaseSize size;
  size.block_size =
    duckdb::Settings::Get<duckdb::DefaultBlockSizeSetting>(context);
  ReadEntry<duckdb::DatabaseEntry>(
    GetName().GetIdentifierName(), [&](const duckdb::DatabaseEntry& database) {
      const auto& options = database.Options();
      if (const auto it = options.find(kBlockSizeSetting);
          it != options.end()) {
        size.block_size = it->second.GetValue<duckdb::idx_t>();
      }
    });
  ForEachSearchStorage(
    *this,
    [&](SearchTableEntry& table) {
      size.bytes += table.Storage()->GetStats().indexSize;
    },
    [&](InvertedIndexEntry& index) {
      size.bytes += index.Storage()->GetStats().indexSize;
    });
  return size;
}

std::vector<std::shared_ptr<search::Store>> SearchTableStorages(
  SereneDBCatalog& catalog) {
  std::vector<std::shared_ptr<search::Store>> tables;
  ForEachSearchStorage(
    catalog,
    [&](SearchTableEntry& table) { tables.push_back(table.Storage()); },
    std::nullopt);
  return tables;
}

duckdb::optional_ptr<SereneDBCatalog> DefaultSereneDBCatalog(
  duckdb::ClientContext& context) {
  auto catalog = duckdb::Catalog::GetCatalogEntry(
    context, duckdb::DatabaseManager::GetDefaultDatabase(context));
  if (!catalog || !IsSereneDB(*catalog)) {
    return nullptr;
  }
  return catalog->Cast<SereneDBCatalog>();
}

bool IsSereneDB(duckdb::Catalog& catalog) {
  return catalog.GetCatalogType() == SereneDBCatalog::kStorageType;
}

}  // namespace sdb::catalog
