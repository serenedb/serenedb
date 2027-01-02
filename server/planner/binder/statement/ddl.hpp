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
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/operation.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/statement/change.hpp"
#include "server/catalog/statement/create.hpp"
#include "server/parser/info/alter.hpp"
#include "server/parser/info/alter_object.hpp"
#include "server/parser/info/alter_role.hpp"
#include "server/parser/info/alter_table.hpp"
#include "server/parser/info/create.hpp"
#include "server/parser/info/create_database.hpp"
#include "server/parser/info/create_dictionary.hpp"
#include "server/parser/info/create_function.hpp"
#include "server/parser/info/create_index.hpp"
#include "server/parser/info/create_job.hpp"
#include "server/parser/info/create_role.hpp"
#include "server/parser/info/create_schema.hpp"
#include "server/parser/info/create_secret.hpp"
#include "server/parser/info/create_sequence.hpp"
#include "server/parser/info/create_server.hpp"
#include "server/parser/info/create_subscription.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/parser/info/create_tablespace.hpp"
#include "server/parser/info/create_trigger.hpp"
#include "server/parser/info/create_type.hpp"
#include "server/parser/info/create_view.hpp"
#include "server/parser/info/grant.hpp"
#include "server/parser/info/object_name.hpp"
#include "server/parser/role_spec.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/bound_statement.hpp"
#include "server/planner/operator/command.hpp"
#include "server/planner/stored_definition.hpp"

namespace duckdb {

BoundStatement BindCreateDatabase(Binder& binder, CreateDatabaseInfo& info);
BoundStatement BindCreateDictionary(Binder& binder, CreateDictionaryInfo& info);
BoundStatement BindCreateFunction(Binder& binder, CreateFunctionInfo& info);
BoundStatement BindCreateIndex(Binder& binder, CreateIndexInfo& info);
BoundStatement BindCreateJob(Binder& binder, CreateJobInfo& info);
BoundStatement BindCreateRole(Binder& binder, CreateRoleInfo& info);
BoundStatement BindCreateSchema(Binder& binder, CreateSchemaInfo& info);
BoundStatement BindCreateSecret(Binder& binder, CreateSecretInfo& info);
BoundStatement BindCreateSequence(Binder& binder, CreateSequenceInfo& info);
BoundStatement BindCreateServer(Binder& binder, CreateServerInfo& info);
BoundStatement BindCreateSubscription(Binder& binder,
                                      CreateSubscriptionInfo& info);
BoundStatement BindCreateTable(Binder& binder, CreateTableInfo& info);
BoundStatement BindCreateTablespace(Binder& binder, CreateTablespaceInfo& info);
BoundStatement BindCreateTrigger(Binder& binder, CreateTriggerInfo& info);
BoundStatement BindCreateType(Binder& binder, CreateTypeInfo& info);
BoundStatement BindCreateView(Binder& binder, CreateViewInfo& info);

BoundStatement BindAlterDatabase(Binder& binder, AlterDatabaseInfo& info);
BoundStatement BindAlterDomain(Binder& binder, AlterDomainInfo& info);
BoundStatement BindAlterEnum(Binder& binder, AlterEnumInfo& info);
BoundStatement BindAlterFunction(Binder& binder, AlterFunctionInfo& info);
BoundStatement BindAlterIndex(Binder& binder, AlterIndexInfo& info);
BoundStatement BindAlterJob(Binder& binder, AlterJobInfo& info);
BoundStatement BindAlterOwned(Binder& binder, AlterOwnedInfo& info);
BoundStatement BindAlterRole(Binder& binder, AlterRoleInfo& info);
BoundStatement BindAlterServer(Binder& binder, AlterServerInfo& info);
BoundStatement BindAlterSettings(Binder& binder, AlterSettingsInfo& info);
BoundStatement BindAlterSubscription(Binder& binder,
                                     AlterSubscriptionInfo& info);
BoundStatement BindAlterTable(Binder& binder, AlterTableInfo& info);
void ConvertRowsOfType(ClientContext& context,
                       const sdb::catalog::RunScope* scope,
                       std::span<const sdb::catalog::Oid> tables,
                       sdb::catalog::Oid type);
BoundStatement BindDefaultPrivileges(Binder& binder,
                                     DefaultPrivilegesInfo& info);
BoundStatement BindGrant(Binder& binder, GrantInfo& info);
BoundStatement BindMembership(Binder& binder, MembershipInfo& info);
BoundStatement BindDropSubscriptions(
  Binder& binder, std::vector<sdb::catalog::Oid> subscriptions);
void CheckSubscription(Binder& binder,
                       const sdb::catalog::Object& subscription);

BoundStatement PlanCommand(std::unique_ptr<const Command> command,
                           std::unique_ptr<LogicalOperator> rows);
BoundStatement BindCommand(Binder& binder,
                           std::unique_ptr<const Command> command,
                           std::unique_ptr<LogicalOperator> rows = nullptr);

template<typename F>
class RunCommand final : public Command {
 public:
  RunCommand(std::string_view name, F run)
    : _name{name}, _run{std::move(run)} {}

  std::string_view Name() const noexcept final { return _name; }
  void Run(ClientContext& context, GlobalSinkState*) const final {
    _run(context);
  }

 private:
  std::string_view _name;
  F _run;
};

template<typename F>
BoundStatement BindRun(Binder& binder, std::string_view name, F run) {
  return BindCommand(binder,
                     std::make_unique<RunCommand<F>>(name, std::move(run)));
}

template<typename F>
BoundStatement BindChange(Binder& binder, std::string_view name, F make) {
  return BindRun(binder, name,
                 [make = std::move(make),
                  scope = binder.GetRunScope()](ClientContext& context) {
                   sdb::catalog::Change change{context, scope.get()};
                   make(change);
                   std::move(change).Apply();
                 });
}

BoundStatement BindTransaction(Binder& binder);

std::shared_ptr<Binder> BinderToRun(ClientContext& context,
                                    const sdb::catalog::RunScope* scope);
BodyScope& RunsIn(Binder& binder, sdb::catalog::Oid place);

struct StoredDefault {
  const ParsedExpression* value = nullptr;
  const sdb::catalog::Object* holder = nullptr;
};

StoredDefault FindDefault(const sdb::catalog::CatalogView& view,
                          const sdb::catalog::Object& table,
                          const LogicalType& type, const ParsedExpression* own);

void RunStatement(Binder& binder, SQLStatement&& statement);
void RunStatement(ClientContext& context, const sdb::catalog::RunScope* scope,
                  SQLStatement&& statement);
void RunTogether(Binder& binder, std::vector<BoundStatement> statements);

struct CopiedIndex {
  sdb::catalog::Oid oid = 0;
  CreateIndexInfo info;
  std::string comment;
};

void CopyIndexes(ClientContext& context, const sdb::catalog::RunScope* scope,
                 sdb::catalog::Oid table, std::span<const CopiedIndex> indexes);

BoundStatement BindNotice(Binder& binder, std::string_view name,
                          std::string message);
BoundStatement BindCreate(Binder& binder, std::string_view name,
                          sdb::catalog::NewObject created);
BoundStatement BindRedefine(
  Binder& binder, std::string_view name, const sdb::catalog::Object& object,
  std::shared_ptr<const sdb::catalog::Definition> after);
BoundStatement BindDropPart(Binder& binder, std::string_view name,
                            const sdb::catalog::Object& object,
                            sdb::catalog::Oid part, bool default_only = false);

struct FoundTarget {
  const sdb::catalog::Object* object = nullptr;
  sdb::catalog::Oid part = 0;
  const sdb::catalog::Object* server = nullptr;
  std::vector<std::string> path;
  std::string missing;
};

struct SoughtTarget {
  ObjectType type = ObjectType::Table;
  bool if_exists = false;
  bool any_relation = false;
  bool dropped = false;
  bool named_as_written = false;
  const ObjectName& name;
  sdb::catalog::AclMode use = sdb::catalog::AclMode::NoRights;
};

FoundTarget FindTarget(Binder& binder, const SoughtTarget& sought);
FoundTarget FindTarget(Binder& binder, const AlterTarget& target,
                       sdb::catalog::AclMode use);
std::optional<BoundStatement> AlterElsewhere(Binder& binder,
                                             std::string_view name,
                                             FoundTarget& found,
                                             const AlterInfo& info);
void RefuseBuiltin(Binder& binder, const sdb::catalog::Object& object,
                   bool dropped, std::string_view arguments = {});
sdb::catalog::Functions FindRoutines(Binder& binder, const SoughtTarget& sought,
                                     std::string* missing);
FoundTarget FindTrigger(Binder& binder, const QualifiedName& table,
                        const Identifier& name, bool if_exists);

const sdb::catalog::Object* PlaceOfSchema(Binder& binder,
                                          const QualifiedName& schema);
const sdb::catalog::Object& CurrentPlace(Binder& binder);
const sdb::catalog::Object& CurrentDatabase(Binder& binder,
                                            std::string_view statement);
void RequireInstance(Binder& binder, std::string_view statement,
                     std::string_view instead);
void LogStatement(ClientContext& context, std::string_view statement,
                  std::string_view name);
void RequireLeft(ClientContext& context, const sdb::catalog::Object& place,
                 std::string_view action);
void AwaitLeft(ClientContext& context, const sdb::catalog::Object& place,
               std::string_view action, bool force = false);
const sdb::catalog::Object* FindRole(Binder& binder, const RoleSpec& role,
                                     bool if_exists = false);
//! The roles with the given names, each of which passes the check
std::vector<sdb::catalog::Oid> OidsOf(
  Binder& binder, const std::vector<RoleSpec>& roles,
  absl::FunctionRef<void(const sdb::catalog::Object&)> check =
    [](const sdb::catalog::Object&) {});
std::vector<sdb::catalog::Oid> GranteesOf(Binder& binder,
                                          const std::vector<RoleSpec>& roles);

void Writes(Binder& binder, sdb::catalog::Oid object);
sdb::catalog::RemoteChange ForServer(Binder& binder,
                                     const sdb::catalog::Object& server,
                                     std::vector<std::string> path,
                                     std::unique_ptr<SQLStatement> statement);
BoundStatement SendToServer(Binder& binder, std::string_view name,
                            const sdb::catalog::Object& server,
                            std::vector<std::string> path,
                            std::unique_ptr<SQLStatement> statement);

Value EvaluateOption(Binder& binder, const ParsedExpression& expression,
                     std::string_view clause);
sdb::catalog::Options EvaluateOptions(Binder& binder,
                                      const ParsedOptions& options,
                                      std::string_view clause);

struct NewPlace {
  sdb::catalog::CreateTarget in;
  const sdb::catalog::Object* session_object = nullptr;
  std::string notice;
  bool explicit_schema = false;
};

NewPlace WhereToCreate(Binder& binder, const CreateInfo& info);
void BecomeTemporary(Binder& binder, NewPlace& place, std::string_view noun,
                     const Identifier& name);
[[noreturn]] void ThrowUsesTemporary(Binder& binder,
                                     const sdb::catalog::Object& used,
                                     std::string_view holder);

std::optional<BoundStatement> SkipExisting(Binder& binder,
                                           std::string_view command,
                                           const CreateInfo& info,
                                           sdb::catalog::Oid scope,
                                           bool session = false);
std::optional<BoundStatement> SendOrSkip(Binder& binder,
                                         std::string_view command,
                                         const CreateInfo& info,
                                         const NewPlace& place);

template<typename Tree>
auto StoreTree(Binder& binder, const StoredIn& in, const Tree& parsed,
               const sdb::catalog::Object*& session_object) {
  auto stored = Store(binder, in, parsed);
  if (!session_object) {
    session_object = stored.session_object.get();
  }
  return stored;
}

template<typename Make>
auto MakeIn(Binder& binder, NewPlace& place, std::string_view noun,
            const Identifier& name, Make make) {
  auto made = make();
  if (place.session_object && !place.in.temporary) {
    BecomeTemporary(binder, place, noun, name);
    made = make();
  }
  return made;
}

template<typename Names>
void CheckColumnNames(Names&& names) {
  irs::containers::FlatHashSet<std::string_view> seen;
  for (const Identifier& name : names) {
    if (!seen.insert(name.GetIdentifierName()).second) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
        ERR_MSG("column \"", name, "\" specified more than once"));
    }
  }
}

std::shared_ptr<Binder> BinderOfTypesIn(Binder& binder,
                                        sdb::catalog::Oid schema);
LogicalType BindStoredType(Binder& binder, LogicalType type,
                           const sdb::catalog::Object*& session_object,
                           std::string_view column = {});
void RequireUsage(Binder& binder, const LogicalType& type);
const sdb::catalog::Object* SessionObjectOf(
  const sdb::catalog::CatalogView& view,
  std::span<const sdb::catalog::Oid> uses);
sdb::catalog::Oid TablespaceFor(Binder& binder, const Identifier& written,
                                sdb::catalog::Oid database,
                                std::string_view refusal = {});

}  // namespace duckdb
