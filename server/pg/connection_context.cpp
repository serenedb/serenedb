////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "pg/connection_context.h"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <iresearch/common/error_data.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/formats/copy_from.hpp>
#include <iresearch/main/client_config.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/prepared_statement_data.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/network/io_thread_pool.hpp>
#include <iresearch/planner/operator/logical_execute.hpp>
#include <iresearch/planner/operator/logical_prepare.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <utility>

#include "catalog/definition.h"
#include "catalog/rights.h"
#include "catalog/transaction.h"
#include "catalog/transactions.h"
#include "catalog/version.h"
#include "catalog/view.h"
#include "connector/duckdb_copy_filesystem.h"
#include "connector/partial_index_scan.h"
#include "network/send_gate.h"
#include "pg/column_origin.h"
#include "query/login_settings.h"

namespace sdb::pg {

LoginCheck RequireLoginRole(std::string_view user, std::string_view dbname) {
  const auto stored = catalog::Transactions::Get().Published();
  const auto& role =
    stored->Find(stored->Find({0, catalog::NameSet::Roles, user}));
  if (!role || catalog::IsBuiltin(role->header.oid)) {
    return {.error = SQL_ERROR_DATA(
              ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
              ERR_MSG("role \"", user, "\" does not exist"))};
  }
  const auto& of_role = role->As<catalog::RoleDefinition>();
  if (!Has(of_role.options, catalog::RoleOption::Login)) {
    return {.error = SQL_ERROR_DATA(
              ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
              ERR_MSG("role \"", user, "\" is not permitted to log in"))};
  }
  const auto& database = stored->Find(FindDatabase(*stored, dbname));
  const catalog::CatalogView view{stored, stored, stored};
  if (!database ||
      !Check(view,
             *stored->Roles().Find(role->header.oid, database->header.oid),
             *database, catalog::AclMode::Connect)) {
    return {.error = SQL_ERROR_DATA(
              ERR_CODE(ERRCODE_INVALID_CATALOG_NAME),
              ERR_MSG("database \"", dbname, "\" does not exist"))};
  }
  const auto& of_database = database->As<catalog::DatabaseDefinition>();
  if (!of_database.allow_connections) {
    return {.error = SQL_ERROR_DATA(
              ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
              ERR_MSG("database \"", dbname,
                      "\" is not currently accepting connections"))};
  }
  return {
    .login = {.role = role->header.oid,
              .database = database->header.oid,
              .path = LoginPath(*stored, role->header.oid,
                                database->header.oid)},
    .superuser = Has(of_role.options, catalog::RoleOption::Superuser),
    .role_conn_limit = of_role.connection_limit,
    .database_conn_limit = of_database.connection_limit,
  };
}

void CheckConnectionLimits(const LoginCheck& login, std::string_view user,
                           std::string_view dbname) {
  if (login.superuser) {
    return;
  }
  auto& registry = ProgressRegistry::Instance();
  if (login.role_conn_limit >= 0 &&
      registry.SessionsOf(login.login.role) >
        static_cast<size_t>(login.role_conn_limit)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_TOO_MANY_CONNECTIONS),
                    ERR_MSG("too many connections for role \"", user, "\""));
  }
  if (login.database_conn_limit >= 0 &&
      registry.SessionsIn(login.login.database) >
        static_cast<size_t>(login.database_conn_limit)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_TOO_MANY_CONNECTIONS),
      ERR_MSG("too many connections for database \"", dbname, "\""));
  }
}

}  // namespace sdb::pg
namespace sdb {
namespace {

constexpr std::string_view kRoleSetting = "role";
constexpr std::string_view kSessionRoleSetting = "session_authorization";

std::string PublishedName(catalog::Oid oid) {
  const auto stored = catalog::Transactions::Get().Published();
  const auto& object = stored->Find(oid);
  return object ? object->header.name : std::string{};
}

class CopyNotices final : public duckdb::CopyNotices {
 public:
  explicit CopyNotices(ConnectionContext& context) : _context{context} {}

  void Notice(const std::string& message) final {
    _context.AddNotice(SQL_ERROR_DATA(ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
                                      ERR_MSG(message)));
  }

 private:
  ConnectionContext& _context;
};

}  // namespace

catalog::Login LoginAs(catalog::Oid role, catalog::Oid database) {
  const auto stored = catalog::Transactions::Get().Published();
  return {
    .role = role,
    .database = database,
    .path = LoginPath(*stored, role, database),
  };
}

ConnectionContext::ConnectionContext(const SessionIdentity& identity)
  : duckdb::ClientContext{identity.login},
    _user{PublishedName(identity.login.role)},
    _system_user{identity.system_user},
    _login_claims{identity.claims},
    _cancel_registry{identity.cancel_registry},
    _send_buffer{identity.send_buffer},
    _send_gate{identity.send_gate},
    _progress{std::make_shared<pg::ProgressSource>()} {
  PublishSuperuser();
  if (!_login_claims.empty()) {
    constexpr std::string_view kClaims = "request.jwt.claims";
    SetSetting(kClaims, _login_claims);
    duckdb::Settings::KeepAsDefault(*this, kClaims);
  }
  const auto& login = Session().LoggedIn();
  _progress->pid = login.process;
  _progress->datid = login.database;
  _progress->user = _user;
  _progress->database = PublishedName(login.database);
  _progress->client_backend = identity.client_backend;
  _progress->role = login.role;
  _progress->backend_start_us = duckdb::Timestamp::GetCurrentTimestamp().value;
  _progress->status.Write({.state_change_us = _progress->backend_start_us});
  _progress->ctx = this;
  registered_state->Insert(duckdb::CopyNotices::NAME,
                           std::make_shared<CopyNotices>(*this));
}

ConnectionContext::~ConnectionContext() {
  SDB_ASSERT(!irs::network::IoThreadPool::OnIoThread());
  if (!duckdb::Exception::UncaughtException()) {
    try {
      Destroy();
    } catch (...) {
    }
  }
  ConsumeNotices([](auto&) {});
  pg::ProgressRegistry::Instance().CollectTransactions(*_progress);
}

void ConnectionContext::SetCurrentRole(catalog::Oid role) {
  Session().SetCurrentRole(role);
  PublishSuperuser();
}

void ConnectionContext::SetSessionRole(catalog::Oid role) {
  Session().SetSessionRole(role);
  SetCurrentRole(role);
}

void ConnectionContext::PublishSuperuser() {
  const auto role = Session().CurrentRole();
  const auto is_superuser = [&](const catalog::CatalogVersion& stored) {
    const auto* access = stored.Roles().Find(role);
    return access && access->superuser;
  };
  SetSetting("is_superuser",
             duckdb::Value{Session().HasTransaction()
                             ? is_superuser(View().Stored())
                             : is_superuser(
                                 *catalog::Transactions::Get().Published())});
}

void ConnectionContext::PublishApplicationName() {
  const auto number =
    Session().SettingsNumber() +
    irs::Runtime::Get().Config().user_settings.Version();
  if (number == _published_settings) {
    return;
  }
  _published_settings = number;
  if (const auto name = Get("application_name")) {
    _progress->SetApplicationName(*name);
  }
}

void ConnectionContext::ApplyLoginSettings() {
  const auto stored = catalog::Transactions::Get().Published();
  const auto& login = Session().LoggedIn();
  for (const auto& [name, value] :
       LoginSettings(*stored, login.role, login.database)) {
    if (absl::EqualsIgnoreCase(name, duckdb::SearchPathSetting::Name)) {
      continue;
    }
    try {
      SetSettingChecked(name, value, &catalog::RoleAccess::System());
      duckdb::Settings::KeepAsDefault(*this, name);
    } catch (const std::exception& exception) {
      auto notice = irs::pg::ToSqlError(exception);
      notice.errcode = ERRCODE_WARNING;
      AddNotice(std::move(notice));
    }
  }
  PublishApplicationName();
}

void ConnectionContext::PreventInTransactionBlock(
  std::string_view statement) const {
  if (Session().InTransactionBlock()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
      ERR_MSG(statement, " cannot run inside a transaction block"));
  }
}

std::optional<std::string> ConnectionContext::Get(std::string_view key) {
  duckdb::Value value;
  if (TryGetCurrentSetting(key, value)) {
    return duckdb::Settings::FormatDisplayValue(*this, value).ToString();
  }
  return std::nullopt;
}

void ConnectionContext::SetSetting(std::string_view key, duckdb::Value value) {
  const auto* option = duckdb::DBConfig::GetOptionByName(key);
  SDB_ASSERT(option);
  config.user_settings.Set(option->index, std::move(value));
  Session().SettingChanged();
}

void ConnectionContext::SetSettingChecked(std::string_view key,
                                          std::string_view value,
                                          const catalog::RoleAccess* role) {
  RunFunctionInTransaction([&] {
    duckdb::Settings::Change(*this, key, duckdb::SetScope::SESSION,
                             duckdb::Value{value}, role ? role : &Role());
  });
  PublishApplicationName();
}

void ConnectionContext::OnSettingChange(std::string_view name,
                                        duckdb::SetScope scope,
                                        const duckdb::Value& previous) {
  Session().SettingChanged();
  const bool is_local = scope == duckdb::SetScope::LOCAL;
  Save(name, is_local, previous);
  if (name == kSessionRoleSetting) {
    duckdb::Value role;
    TryGetCurrentSetting(kRoleSetting, role);
    Save(kRoleSetting, is_local, std::move(role));
  }
}

void ConnectionContext::Save(std::string_view name, bool is_local,
                             duckdb::Value previous) {
  SavedSetting saved{
    .value = std::move(previous),
    .session_role = Session().SessionRole(),
    .current_role = Session().CurrentRole(),
  };
  auto [it, inserted] = _changed_settings.try_emplace(std::string{name});
  auto& changed = it->second;
  if (inserted) {
    changed.before = saved;
  }
  if (!is_local) {
    changed.after_commit.reset();
  } else if (!changed.after_commit) {
    changed.after_commit = std::move(saved);
  }
}

void ConnectionContext::Restore(std::string_view name,
                                const SavedSetting& saved) noexcept try {
  if (name == kRoleSetting || name == kSessionRoleSetting) {
    Session().SetSessionRole(saved.session_role);
    SetCurrentRole(saved.current_role);
  }
  duckdb::Settings::Restore(*this, name, saved.value);
  Session().SettingChanged();
} catch (const std::exception& e) {
  WarnUser(absl::StrCat("could not restore setting \"", name,
                        "\": ", duckdb::ErrorData{e}.RawMessage()));
}

void ConnectionContext::OnTransactionEnd(bool committed) noexcept {
  if (std::exchange(_query_in_transaction, false)) {
    (committed ? _progress->xact_commit : _progress->xact_rollback)
      .fetch_add(1, std::memory_order_relaxed);
  }
  for (const auto& [name, changed] : _changed_settings) {
    if (!committed) {
      Restore(name, changed.before);
    } else if (changed.after_commit) {
      Restore(name, *changed.after_commit);
    }
  }
  _changed_settings.clear();
}

bool ConnectionContext::EmitWarning(std::string_view message,
                                    std::string_view subtype) {
  auto code = ERRCODE_WARNING;
  if (subtype == "SUCCESSFUL_COMPLETION") {
    code = ERRCODE_SUCCESSFUL_COMPLETION;
  } else if (subtype == "NO_ACTIVE_SQL_TRANSACTION") {
    code = ERRCODE_NO_ACTIVE_SQL_TRANSACTION;
  } else if (subtype == "ACTIVE_SQL_TRANSACTION") {
    code = ERRCODE_ACTIVE_SQL_TRANSACTION;
  } else if (subtype == "PRIVILEGE_NOT_GRANTED") {
    code = ERRCODE_WARNING_PRIVILEGE_NOT_GRANTED;
  } else if (subtype == "PRIVILEGE_NOT_REVOKED") {
    code = ERRCODE_WARNING_PRIVILEGE_NOT_REVOKED;
  }
  AddNotice(SQL_ERROR_DATA(ERR_CODE(code), ERR_MSG(message)));
  return true;
}

void ConnectionContext::OnQueryBegin() {
  if (_internal_statements != 0) {
    return;
  }
  const bool continues = std::exchange(_query_in_transaction, true);
  auto& session = Session();
  _progress->BeginQuery(GetCurrentQuery(),
                        continues || !session.HasTransaction()
                          ? duckdb::Timestamp::GetCurrentTimestamp().value
                          : session.Active().Start().value,
                        continues);
  if (pending_copy_command != pg::ProgressCommand::None) {
    auto& metrics = _progress->metrics;
    metrics.SetCommand(pending_copy_command);
    if (pending_copy_command == pg::ProgressCommand::CreateTableAs) {
      metrics.SetPhase(pg::progress_phase::CreateTableAs::Ingesting);
    }
    metrics.SetIoType(pending_copy_io);
    pg::ProgressMetrics::Set(metrics.relid, pending_copy_relid);
    pending_copy_command = pg::ProgressCommand::None;
    pending_copy_io = pg::ProgressIoType::None;
    pending_copy_relid = 0;
  }
}

void ConnectionContext::OnQueryEnd() {
  copy_stdin_open_count = 0;
  if (_send_gate) {
    _send_gate->EndQuery();
  }
  PublishApplicationName();
  if (!_progress->client_backend && _internal_statements == 0) {
    ReportIdle();
  }
}

void ConnectionContext::ReportIdle() {
  PublishApplicationName();
  _progress->ReportIdle(pg::IdleState(Session()));
}

void ConnectionContext::ReportRefusedQuery(std::string_view query) {
  _progress->BeginQuery(query, duckdb::Timestamp::GetCurrentTimestamp().value,
                        _query_in_transaction);
}

void ConnectionContext::OnBoundPlan(duckdb::Binder& binder,
                                    duckdb::LogicalOperator& plan,
                                    duckdb::PreparedStatementData& prepared) {
  connector::FilterPartialIndexScans(*this, plan);
  if (!_progress->client_backend) {
    return;
  }
  auto* shown = [&] {
    switch (plan.type) {
      case duckdb::LogicalOperatorType::LOGICAL_PREPARE:
        return plan.Cast<duckdb::LogicalPrepare>().prepared.get();
      case duckdb::LogicalOperatorType::LOGICAL_EXECUTE:
        return plan.Cast<duckdb::LogicalExecute>().prepared.get();
      default:
        return &prepared;
    }
  }();
  if (shown == &prepared) {
    prepared.origins = pg::OriginsOf(binder, plan);
    return;
  }
  if (!plan.children.empty()) {
    shown->origins = pg::OriginsOf(binder, *plan.children.front());
  }
  if (plan.type == duckdb::LogicalOperatorType::LOGICAL_EXECUTE) {
    prepared.origins = shown->origins;
  }
}

duckdb::optional_ptr<duckdb::CopyOutputGate>
ConnectionContext::GetCopyOutputGate(std::string_view file_path) {
  if (file_path != connector::kDevStdout) {
    return nullptr;
  }
  return _send_gate;
}

std::shared_ptr<duckdb::ClientContext> CreateClientContext() {
  const auto stored = catalog::Transactions::Get().Published();
  const auto database = stored->Find(
    {0, catalog::NameSet::Places, irs::StaticStrings::kDefaultDatabase});
  auto login = LoginAs(catalog::kBootstrapRole, database);
  if (database == 0) {
    static const auto kShellPath = std::make_shared<const catalog::SearchPath>(
      catalog::ParseSearchPath("public, pg_temp"));
    login.path = kShellPath;
  }
  return std::make_shared<ConnectionContext>(
    SessionIdentity{.login = std::move(login)});
}

std::unique_ptr<duckdb::Connection> MakeConnection(
  const SessionIdentity& identity) {
  return std::make_unique<duckdb::Connection>(
    std::make_shared<ConnectionContext>(identity));
}

void HandNotices(ConnectionContext& ctx, const NoticeTarget& target) {
  if (target.forward_to) {
    ctx.ConsumeNotices([&](irs::pg::SqlErrorData& notice) {
      target.forward_to->AddNotice(std::move(notice));
    });
    return;
  }
  ctx.ConsumeNotices([&](const irs::pg::SqlErrorData& notice) {
    SDB_IF_FAILURE("log_notice_fails") {
      THROW_SQL_ERROR(ERR_MSG("injected notice log failure"));
    }
    SDB_WARN(GENERAL, target.what, " \"", target.name, "\": ", notice.errmsg);
  });
}

SystemConnection::SystemConnection(const SessionIdentity& identity,
                                   const NoticeTarget& notices)
  : conn{MakeConnection(identity)},
    progress{ConnectionContext::Get(*conn->context).ProgressSource()},
    notices{notices} {}

SystemConnection::~SystemConnection() {
  auto& context = ConnectionContext::Get(*conn->context);
  if (context.Session().HasTransaction()) {
    context.Session().Rollback(context);
  }
  try {
    HandNotices(context, notices);
  } catch (...) {
  }
}

}  // namespace sdb
