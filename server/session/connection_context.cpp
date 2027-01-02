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

#include "server/session/connection_context.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <utility>

#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/instance_directory.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/version.hpp"
#include "server/catalog/view.hpp"
#include "server/formats/copy/file_system.hpp"
#include "server/function/ai/common.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/network/io/thread_pool.hpp"
#include "server/network/send_gate.hpp"
#include "server/parser/options.hpp"
#include "server/planner/column_origin.hpp"
#include "server/planner/operator/execute.hpp"
#include "server/planner/operator/prepare.hpp"
#include "server/session/active_query_context.hpp"
#include "server/session/planned_ahead.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/profiler/query_profiler.hpp"
#include "server/session/settings/login.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::pg {

LoginCheck RequireLoginRole(std::string_view user, std::string_view dbname) {
  const auto stored = catalog::Transactions::Get().Published();
  const auto& role = FindRole(*stored, user);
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
              .path =
                LoginPath(*stored, role->header.oid, database->header.oid),
              .client = true},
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

std::string PublishedName(catalog::Oid oid) {
  const auto stored = catalog::Transactions::Get().Published();
  const auto& object = stored->Find(oid);
  return object ? object->header.name : std::string{};
}

}  // namespace

catalog::Login LoginAs(catalog::Oid role, catalog::Oid database) {
  const auto stored = catalog::Transactions::Get().Published();
  return {
    .role = role,
    .database = database,
    .path = LoginPath(*stored, role, database),
  };
}

catalog::Login EmbeddedLogin() {
  const auto stored = catalog::Transactions::Get().Published();
  const auto database = stored->Find(
    {0, catalog::NameSet::Places, irs::StaticStrings::kDefaultDatabase});
  auto login = LoginAs(catalog::kBootstrapRole, database);
  if (database == 0) {
    static const auto kShellPath = std::make_shared<const catalog::SearchPath>(
      catalog::ParseSearchPath("public, pg_temp"));
    login.path = kShellPath;
  }
  return login;
}

ConnectionContext::ConnectionContext(const SessionIdentity& identity)
  : duckdb::ClientContext{_files},
    profiler{std::make_shared<duckdb::QueryProfiler>(*this)},
    _session{std::make_unique<catalog::Session>(identity.login)},
    _session_logger{irs::Runtime::Get().Logs().CreateLogger({
      .scope = duckdb::LogContextScope::CONNECTION,
      .connection_id = _session->Number(),
    })},
    _user{PublishedName(identity.login.role)},
    _system_user{identity.system_user},
    _login_claims{identity.claims},
    _work{identity.work},
    _cancel_registry{identity.cancel_registry},
    _send_buffer{identity.send_buffer},
    _send_gate{identity.send_gate},
    _progress{std::make_shared<pg::ProgressSource>()} {
  logger = _session_logger;
  PublishSuperuser();
  SetSetting(duckdb::SessionAuthorizationSetting::Name, _user);
  SessionSettings::KeepAsDefault(*this,
                                 duckdb::SessionAuthorizationSetting::Name);
  if (!_login_claims.empty()) {
    SetSetting(duckdb::RequestJwtClaimsSetting::Name, _login_claims);
    SessionSettings::KeepAsDefault(*this,
                                   duckdb::RequestJwtClaimsSetting::Name);
  }
  const auto& login = Session().LoggedIn();
  _progress->pid = login.process;
  _progress->datid = login.database;
  _progress->user = _user;
  _progress->database = PublishedName(login.database);
  _progress->client_backend = login.client;
  _progress->role = login.role;
  _progress->backend_start_us = duckdb::Timestamp::GetCurrentTimestamp().value;
  _progress->network = identity.network;
  _progress->status.Write({.state_change_us = _progress->backend_start_us});
  _progress->ctx = this;
  if (Listed()) {
    pg::ProgressRegistry::Instance().Register(_progress);
  }
}

ConnectionContext::~ConnectionContext() {
  SDB_ASSERT(!irs::network::IoThreadPool::OnIoThread());
  try {
    Destroy();
  } catch (...) {
  }
  ConsumeNotices([](auto&) {});
  LeaveRegistry();
}

void ConnectionContext::Destroy() {
  auto lock = LockContext();
  CleanupInternal(lock);
  if (_session->HasTransaction()) {
    _session->Rollback(*this);
  }
}

catalog::Transaction& ConnectionContext::Transaction() const {
  SDB_ASSERT(_session->HasTransaction());
  return _session->Active();
}

const catalog::RoleAccess& ConnectionContext::Role(
  catalog::Oid bound, catalog::Oid database) const {
  const auto* access =
    View().Role(bound ? bound : _session->CurrentRole(),
                database ? database : _session->LoggedIn().database);
  return access ? *access : catalog::RoleAccess::Nobody();
}

catalog::VersionPtr ConnectionContext::OtherCatalogHolding(
  catalog::Oid oid) const {
  if (View().Holding(oid)) {
    return nullptr;
  }
  if (replayed && replayed->Holding(oid)) {
    return replayed;
  }
  const auto directory = Transaction().DirectoryHolding(oid);
  return directory ? directory->Version() : nullptr;
}

void ConnectionContext::LeaveRegistry() {
  if (Listed()) {
    _progress->Detach();
    pg::ProgressRegistry::Instance().Unregister(_progress.get());
  }
}

std::string ConnectionContext::LogText(
  const irs::pg::SqlErrorData& notice) const {
  return _work.empty() ? notice.errmsg
                       : absl::StrCat(_work, ": ", notice.errmsg);
}

void ConnectionContext::QueueForClient(irs::pg::SqlErrorData notice) {
  const auto level =
    irs::pg::IsWarning(notice) ? MessageLevel::Warning : MessageLevel::Notice;
  if (!_progress->client_backend ||
      level < duckdb::Settings::Get<duckdb::ClientMinMessagesSetting>(*this)) {
    return;
  }
  auto* node = new NoticeNode{std::move(notice), nullptr};
  node->next = _notices.load(std::memory_order_relaxed);
  while (!_notices.compare_exchange_weak(
    node->next, node, std::memory_order_release, std::memory_order_relaxed)) {
  }
}

void ConnectionContext::AddNotice(irs::pg::SqlErrorData notice) {
  if (irs::pg::IsWarning(notice)) {
    DUCKDB_LOG_WARNING(*this, LogText(notice));
  } else if (!_work.empty()) {
    SDB_INFO(GENERAL, LogText(notice));
  }
  QueueForClient(std::move(notice));
}

void ConnectionContext::WarnUserNoThrow(
  irs::pg::SqlErrorData warning) noexcept {
  SDB_WARN(GENERAL, LogText(warning));
  QueueForClient(std::move(warning));
}

std::shared_ptr<const duckdb::TimestampTzZone> ConnectionContext::TimeZone() {
  return duckdb::ICUDateFunc::BindData{*this}.zone;
}

void ConnectionContext::ChooseRole(catalog::Oid role) {
  Session().ChooseRole(role);
  PublishSuperuser();
}

void ConnectionContext::SetSessionRole(catalog::Oid role) {
  Session().SetSessionRole(role);
  ChooseRole(0);
}

void ConnectionContext::PublishSuperuser() {
  const auto role = Session().CurrentRole();
  const auto is_superuser = [&](const catalog::CatalogVersion& stored) {
    const auto* access = stored.Roles().Find(role);
    return access && access->superuser;
  };
  SetSetting(
    duckdb::IsSuperuserSetting::Name,
    duckdb::Value{Session().HasTransaction()
                    ? is_superuser(View().Stored())
                    : is_superuser(*catalog::Transactions::Get().Published())});
}

void ConnectionContext::PublishApplicationName() {
  const auto number = Session().SettingsNumber() +
                      irs::Runtime::Get().Config().user_settings.Version();
  if (number == _published_settings) {
    return;
  }
  _published_settings = number;
  if (const auto name = Get(duckdb::ApplicationNameSetting::Name)) {
    _progress->SetApplicationName(*name);
  }
}

void ConnectionContext::ApplyLoginSettings() {
  const auto stored = catalog::Transactions::Get().Published();
  const auto& login = Session().LoggedIn();
  const auto settings = LoginSettings(*stored, login.role, login.database);
  if (settings.empty()) {
    return;
  }
  RunFunctionInTransaction([&] {
    for (const auto& [name, value] : settings) {
      if (absl::EqualsIgnoreCase(name, duckdb::SearchPathSetting::Name)) {
        continue;
      }
      try {
        StartWith(name, value, catalog::RoleAccess::System());
      } catch (const std::exception& exception) {
        auto warning = irs::pg::ToSqlError(exception);
        warning.errcode = ERRCODE_WARNING;
        WarnUserNoThrow(std::move(warning));
      }
    }
  });
}

void ConnectionContext::StartWith(std::string_view setting,
                                  std::string_view value,
                                  const catalog::RoleAccess& role) {
  const auto starting = Session().Start();
  SessionSettings::Change(*this, setting, duckdb::SetScope::SESSION,
                          duckdb::Value{value}, &role);
  SessionSettings::KeepAsDefault(*this, setting);
}

void ConnectionContext::WorkForServer() {
  ChooseRole(0);
  SetSetting(duckdb::RoleSetting::Name, duckdb::Value{"none"});
  SetSetting(duckdb::MaxExecutionTimeSetting::Name, duckdb::Value::BIGINT(0));
  SetSetting(duckdb::DefaultTransactionReadOnlySetting::Name,
             duckdb::Value::BOOLEAN(false));
}

void ConnectionContext::PreventInTransactionBlock(
  std::string_view statement) const {
  if (Session().InTransactionBlock()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
      ERR_MSG(statement, " cannot run inside a transaction block"));
  }
}

duckdb::SettingLookupResult ConnectionContext::TryGetCurrentSetting(
  std::string_view name, duckdb::Value& result) const {
  if (const auto* option = duckdb::RuntimeConfig::GetOptionByName(name)) {
    return SessionSettings::Read(*this, *option, result);
  }
  const auto custom = config.custom_settings.find(name);
  if (custom == config.custom_settings.end()) {
    return {};
  }
  result = custom->second.value;
  return {duckdb::SettingScope::LOCAL};
}

duckdb::SettingLookupResult ConnectionContext::TryGetCurrentSetting(
  const catalog::RunScope* scope, std::string_view name,
  duckdb::Value& result) {
  if (const auto* option = duckdb::RuntimeConfig::GetOptionByName(name)) {
    SessionSettings::CheckRead(catalog::RunRole(*this, scope), name);
    return SessionSettings::Read(*this, scope, *option, result);
  }
  const auto found = TryGetCurrentSetting(name, result);
  if (auto* uses = Uses(); uses && found) {
    uses->NoteSetting(name, result);
  }
  return found;
}

std::optional<std::string> ConnectionContext::Get(std::string_view key) {
  duckdb::Value value;
  return TryGetCurrentSetting(key, value)
           ? SessionSettings::ShownText(*this, key, value)
           : std::nullopt;
}

void ConnectionContext::SetSetting(std::string_view key,
                                   const duckdb::Value& value) {
  SDB_ASSERT(duckdb::RuntimeConfig::GetOptionByName(key));
  SessionSettings::Restore(*this, key, {.value = value});
  Session().SettingChanged();
}

void ConnectionContext::OnSettingChange(std::string_view name,
                                        duckdb::SetScope scope,
                                        duckdb::OwnSetting previous) {
  Session().SettingChanged();
  const bool is_local = scope == duckdb::SetScope::LOCAL;
  Save(name, is_local, std::move(previous));
  if (name == duckdb::SessionAuthorizationSetting::Name) {
    constexpr auto kRole = duckdb::RoleSetting::SettingIndex;
    const auto& settings = config.user_settings;
    const auto* role = settings.Find(kRole);
    Save(duckdb::RoleSetting::Name, is_local,
         {role ? role->value : duckdb::Value{}, settings.IsChosen(kRole)});
  }
}

void ConnectionContext::Save(std::string_view name, bool is_local,
                             duckdb::OwnSetting previous) {
  SavedSetting saved{
    .own = std::move(previous),
    .session_role = Session().SessionRole(),
    .chosen_role = Session().ChosenRole(),
  };
  auto [it, inserted] = _changed_settings.try_emplace(name);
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
  if (name == duckdb::RoleSetting::Name) {
    ChooseRole(saved.chosen_role);
  } else if (name == duckdb::SessionAuthorizationSetting::Name) {
    Session().SetSessionRole(saved.session_role);
    PublishSuperuser();
  }
  SessionSettings::Restore(*this, name, saved.own);
  Session().SettingChanged();
} catch (const std::exception& e) {
  WarnUserNoThrow(SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_WARNING),
    ERR_MSG("could not restore setting \"", name, "\": ", e.what())));
}

void ConnectionContext::OnTransactionEnd(bool committed) noexcept {
  ForgetPlannedAhead();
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

void ConnectionContext::ResetAIQuery() noexcept {
  if (auto* query = ai_query.TryGet()) {
    query->Reset();
  }
}

void ConnectionContext::OnQueryBegin() {
  ResetAIQuery();
  if (_internal_statements != 0) {
    return;
  }
  auto& session = Session();
  const bool continues =
    session.HasTransaction() && std::exchange(_query_in_transaction, true);
  _progress->BeginQuery(GetCurrentQuery(),
                        continues || !session.HasTransaction()
                          ? duckdb::Timestamp::GetCurrentTimestamp().value
                          : session.Active().Start().value,
                        continues);
  if (const auto shown = std::exchange(_next_shown, {});
      shown.command != pg::ProgressCommand::None) {
    auto& metrics = _progress->metrics;
    metrics.SetCommand(shown.command);
    if (shown.command == pg::ProgressCommand::CreateTableAs) {
      metrics.SetPhase(pg::progress_phase::CreateTableAs::Ingesting);
    }
    metrics.SetIoType(shown.io);
    pg::ProgressMetrics::Set(metrics.relid, shown.relid);
  }
}

void ConnectionContext::OnQueryEnd() {
  ResetAIQuery();
  copy_stdin_open_count.store(0, std::memory_order_relaxed);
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

void ConnectionContext::ReportQuery(std::string_view query) {
  _progress->BeginQuery(query, duckdb::Timestamp::GetCurrentTimestamp().value,
                        _query_in_transaction);
}

void ConnectionContext::OnShownPlan(duckdb::Binder& binder,
                                    duckdb::LogicalOperator& plan,
                                    duckdb::PreparedStatementData& prepared) {
  if (!_progress->client_backend) {
    return;
  }
  auto* shown = [&] {
    switch (plan.type) {
      case duckdb::LogicalOperatorType::LOGICAL_PREPARE:
        return irs::utils::downCast<duckdb::LogicalPrepare>(plan)
          .prepared.get();
      case duckdb::LogicalOperatorType::LOGICAL_EXECUTE:
        return irs::utils::downCast<duckdb::LogicalExecute>(plan)
          .prepared.get();
      default:
        return &prepared;
    }
  }();
  if (shown == &prepared) {
    prepared.origins = pg::OriginsOf(binder, plan);
    return;
  }
  if (shown->origins.empty() && !plan.children.empty()) {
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

void ConnectionContext::NameTimeout(irs::pg::SqlErrorData& error) const {
  if (error.errcode == ERRCODE_QUERY_CANCELED && !error.remote &&
      TimeLeft() <= absl::ZeroDuration()) {
    error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_QUERY_CANCELED),
                           ERR_MSG(irs::pg::kStatementTimeout));
  }
}

void ConnectionContext::ProcessError(irs::pg::SqlErrorData& error,
                                     std::string_view query) const {
  NameTimeout(error);
  if (ERRCODE_TO_CATEGORY(error.errcode) == ERRCODE_INTERNAL_ERROR &&
      !error.remote) {
    DUCKDB_LOG_ERROR(*this, absl::StrCat(irs::pg::FullMessage(error, query),
                                         "\nSTATEMENT: ", query));
  }
}

duckdb::QueryProgress ConnectionContext::GetQueryProgress() {
  absl::MutexLock lock{_query_progress_lock};
  if (_read_progress_bar) {
    try {
      _read_progress_bar->Update(false);
      _query_progress = _read_progress_bar->GetDetailedQueryProgress();
    } catch (const std::exception&) {
      _query_progress.Initialize();
    }
  }
  return _query_progress;
}

duckdb::ParserOptions ConnectionContext::GetParserOptions() {
  return {
    .integer_division =
      duckdb::Settings::Get<duckdb::IntegerDivisionSetting>(*this),
    .context = *this,
  };
}

duckdb::ClientProperties ConnectionContext::GetClientProperties() {
  return {
    .time_zone = duckdb::Settings::Get<duckdb::TimeZoneSetting>(*this),
    .arrow_offset_size =
      duckdb::Settings::Get<duckdb::ArrowLargeBufferSizeSetting>(*this)
        ? duckdb::ArrowOffsetSize::LARGE
        : duckdb::ArrowOffsetSize::REGULAR,
    .arrow_use_list_view =
      duckdb::Settings::Get<duckdb::ArrowOutputListViewSetting>(*this),
    .arrow_lossless_conversion =
      duckdb::Settings::Get<duckdb::ArrowLosslessConversionSetting>(*this),
    .arrow_output_version =
      duckdb::Settings::Get<duckdb::ArrowOutputVersionSetting>(*this),
    .client_context = this,
  };
}

}  // namespace sdb
