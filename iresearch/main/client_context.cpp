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

#include "iresearch/main/client_context.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <optional>
#include <utility>

#include "catalog/lookup.hpp"
#include "catalog/plan_uses.hpp"
#include "catalog/session.hpp"
#include "catalog/source.hpp"
#include "catalog/transaction.hpp"
#include "catalog/view.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/opener_file_system.hpp"
#include "iresearch/common/time_point.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/execution/column_binding_resolver.hpp"
#include "iresearch/execution/operator/helper/physical_execute.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/active_query_context.hpp"
#include "iresearch/main/client_buffer_manager.hpp"
#include "iresearch/main/parse_iterator.hpp"
#include "iresearch/main/prepared_statement.hpp"
#include "iresearch/main/prepared_statement_data.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/remote_parent_folder.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parser/parser_options.hpp"
#include "iresearch/parser/statement/execute_statement.hpp"
#include "iresearch/parser/statement/prepare_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/logical_plan_verifier.hpp"
#include "iresearch/planner/planner.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kHandlePrefix = "sdb_prepared_";

ABSL_CONST_INIT absl::Mutex gAwaitMutex{absl::kConstInit};

absl::Duration TimeLeft(const optional_idx& deadline) {
  if (!deadline.IsValid()) {
    return absl::InfiniteDuration();
  }
  const auto left =
    static_cast<int64_t>(deadline.GetIndex()) - TimePoint::Now();
  return absl::Nanoseconds(TimePoint::ToNanos(left));
}

bool DeadlinePassed(const optional_idx& deadline) {
  return deadline.IsValid() &&
         static_cast<idx_t>(TimePoint::Now()) >= deadline.GetIndex();
}

bool Covers(std::string_view granted, std::string_view path) {
  if (granted == path) {
    return true;
  }
  if (HasRemoteParentFolder(path)) {
    return false;
  }
  if (!granted.empty() && absl::StartsWith(path, granted) &&
      (granted.ends_with('/') || path[granted.size()] == '/')) {
    return true;
  }
  return FileSystem::HasGlob(granted) &&
         Glob(path.data(), path.size(), granted.data(), granted.size());
}

}  // namespace

ClientContext::ClientContext(sdb::catalog::Login login)
  : memory{std::make_shared<SessionMemory>(BufferPool::Get().Root())},
    profiler{std::make_shared<QueryProfiler>(*this)},
    buffer_manager{std::make_unique<ClientBufferManager>(*this)},
    _scheduler_account{irs::Runtime::Get().Scheduler().CreateAccount(
      SchedulerClass::FOREGROUND)},
    _session{std::make_unique<sdb::catalog::Session>(std::move(login))} {
  _session_logger = irs::Runtime::Get().Logs().CreateLogger({
    .scope = LogContextScope::CONNECTION,
    .connection_id = GetConnectionId(),
  });
  logger = _session_logger;
}

ClientContext::~ClientContext() {
  if (!Exception::UncaughtException()) {
    Destroy();
  }
}

void ClientContext::Destroy() {
  auto lock = LockContext();
  CleanupInternal(lock);
  if (_session->HasTransaction()) {
    _session->Rollback(*this);
  }
}

sdb::catalog::Transaction& ClientContext::Transaction() const {
  D_ASSERT(_session->HasTransaction());
  return _session->Active();
}

const sdb::catalog::CatalogView& ClientContext::View() const {
  return Transaction().View();
}

const sdb::catalog::RoleAccess& ClientContext::Role(
  sdb::catalog::Oid bound, sdb::catalog::Oid database) const {
  const auto* access =
    View().Role(bound ? bound : _session->CurrentRole(),
                database ? database : _session->LoggedIn().database);
  return access ? *access : sdb::catalog::RoleAccess::Nobody();
}

void ClientContext::OnSettingChange(std::string_view name, SetScope scope,
                                    OwnSetting previous) {
  _session->SettingChanged();
}

void ClientContext::NameTimeout(ErrorData& error) const {
  if (error.Type() == ExceptionType::INTERRUPT &&
      DeadlinePassed(query_deadline)) {
    error =
      ErrorData{ExceptionType::INTERRUPT, InterruptException::TIMEOUT_MESSAGE};
  }
}

void ClientContext::ProcessError(ErrorData& error,
                                 std::string_view query) const {
  NameTimeout(error);
  error.FinalizeError();
  if (Settings::Get<ErrorsAsJSONSetting>(*this)) {
    error.ConvertErrorToJSON();
  } else {
    error.AddErrorLocation(query);
  }
}

void ClientContext::WarnUser(std::string_view message, int errcode) {
  AddNotice(SQL_ERROR_DATA(ERR_CODE(errcode), ERR_MSG(message)));
}

connection_t ClientContext::GetConnectionId() const {
  return _session->Number();
}

void ClientContext::SetSchedulerAccount(
  std::shared_ptr<SchedulerAccount> account) {
  _scheduler_account = std::move(account);
}

QueryProgress ClientContext::GetQueryProgress() {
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

std::unique_ptr<SQLStatement> ClientContext::ParseStatement(
  std::string_view query) {
  QueryProfiler::Get(*this).StartQuery(query);
  ParseIterator parser{*this, query};
  if (!parser.Peek()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("No statement to prepare!"));
  }
  auto statement = parser.GetStatement();
  if (parser.HasMore()) {
    ThrowSeveralStatements();
  }
  return statement;
}

std::unique_ptr<LogicalOperator> ClientContext::ExtractPlan(
  std::string_view query) {
  auto statement = ParseStatement(query);
  std::unique_ptr<LogicalOperator> plan;
  RunFunctionInTransaction([&] {
    Planner planner{*this};
    planner.CreatePlan(std::move(statement));
    Optimizer optimizer{*planner.binder, *this};
    plan = optimizer.Optimize(std::move(planner.plan));
    LogicalPlanVerifier::Verify(*plan);
    ColumnBindingResolver{}.VisitOperator(*plan);
    plan->ResolveOperatorTypes();
  });
  return plan;
}

bool ClientContext::IsPreparedStatementHandle(std::string_view name) {
  return name.starts_with(kHandlePrefix);
}

bool ClientContext::IsCurrent(
  std::string_view handle, const std::shared_ptr<PreparedStatementData>& plan) {
  const auto entry = prepared_statements.find(handle);
  if (entry == prepared_statements.end() || entry->second->plan != plan ||
      plan->properties.executes_prepared_statement) {
    return false;
  }
  if (!plan->uses || _session->Aborted()) {
    return true;
  }
  bool current = false;
  RunFunctionInTransaction([&] { current = plan->IsCurrent(*this); });
  return current;
}

std::string ClientContext::NewHandle() {
  std::string handle;
  do {
    handle = absl::StrCat(kHandlePrefix, ++_handles);
  } while (prepared_statements.contains(handle));
  return handle;
}

std::unique_ptr<PreparedStatement> ClientContext::HandleOf(
  std::shared_ptr<PreparedStatementEntry> entry) {
  auto lock = LockContext();
  auto handle = NewHandle();
  auto plan = entry->plan;
  prepared_statements.try_emplace(handle, std::move(entry));
  return std::make_unique<PreparedStatement>(
    shared_from_this(), std::move(handle), std::move(plan));
}

std::shared_ptr<PreparedStatementEntry> ClientContext::AddUnplanned(
  const Identifier& name, std::unique_ptr<SQLStatement> statement) {
  auto prepared = std::make_shared<PreparedStatementData>(statement->type);
  prepared->unbound_statement = std::move(statement);
  prepared->properties.return_type = StatementReturnType::NOTHING;
  prepared->properties.always_require_rebind = true;
  auto entry = std::make_shared<PreparedStatementEntry>(std::move(prepared));
  if (!prepared_statements.try_emplace(name, entry).second) {
    ThrowPreparedExists(name);
  }
  return entry;
}

std::shared_ptr<const PreparedStatementData> ClientContext::BindStatement(
  std::unique_ptr<SQLStatement> statement) {
  auto bound = std::make_shared<PreparedStatementData>(statement->type);
  RunFunctionInTransaction([&] {
    Planner planner{*this};
    planner.CreatePlan(std::move(statement));
    if (planner.plan) {
      OnShownPlan(*planner.binder, *planner.plan, *bound);
    }
    bound->names = std::move(planner.names);
    bound->types = std::move(planner.types);
    bound->properties = planner.properties;
  });
  return bound;
}

std::unique_ptr<PreparedStatement> ClientContext::PrepareInternal(
  ClientContextLock& lock, std::unique_ptr<SQLStatement> statement,
  ParameterTypes types, optional_ptr<const Identifier> name,
  bool failure_keeps_block) {
  auto handle = NewHandle();
  if (statement->type == StatementType::TRANSACTION_STATEMENT) {
    AddUnplanned(Identifier{handle}, std::move(statement));
  } else {
    InitialCleanup(lock);
    auto prepare = std::make_unique<PrepareStatement>();
    prepare->name = Identifier{handle};
    prepare->query = statement->query;
    prepare->stmt_location = statement->stmt_location;
    prepare->statement = std::move(statement);
    if (types) {
      prepare->parameter_type_hints = *types;
    }
    QueryParameters parameters;
    parameters.result_eagerness = ResultEagerness::FORCED;
    parameters.failure_keeps_block = failure_keeps_block;
    RunStatement(lock, std::move(prepare), parameters, false)->ThrowIfError();
  }
  const auto entry = prepared_statements.find(handle);
  D_ASSERT(entry != prepared_statements.end());
  auto prepared = entry->second;
  if (name && !prepared_statements.try_emplace(*name, prepared).second) {
    prepared_statements.erase(handle);
    ThrowPreparedExists(*name);
  }
  return std::make_unique<PreparedStatement>(shared_from_this(),
                                             std::move(handle), prepared->plan);
}

std::unique_ptr<PreparedStatement> ClientContext::Replan(
  const std::shared_ptr<PreparedStatementEntry>& entry,
  std::unique_ptr<SQLStatement> statement, ParameterTypes types) {
  auto lock = LockContext();
  const auto query = statement->query;
  try {
    auto prepared = PrepareInternal(lock, std::move(statement), types, nullptr);
    auto& handle = prepared_statements.find(prepared->GetName())->second;
    entry->Replan(std::move(handle->plan));
    handle = entry;
    return prepared;
  } catch (const std::exception& ex) {
    return std::make_unique<PreparedStatement>(Failed(ex, query));
  }
}

std::unique_ptr<PreparedStatement> ClientContext::PrepareCustomPlan(
  const std::shared_ptr<PreparedStatementEntry>& entry,
  std::unique_ptr<SQLStatement> statement, ParameterTypes types) {
  auto lock = LockContext();
  try {
    constexpr bool kFailureKeepsBlock = true;
    auto prepared = PrepareInternal(lock, std::move(statement), types, nullptr,
                                    kFailureKeepsBlock);
    if (entry) {
      prepared_statements.find(prepared->GetName())
        ->second->MakeCustomPlanOf(entry);
    }
    return prepared;
  } catch (const std::exception& ex) {
    return std::make_unique<PreparedStatement>(ErrorData{ex});
  }
}

std::unique_ptr<PreparedStatement> ClientContext::Prepare(
  std::unique_ptr<SQLStatement> statement, ParameterTypes types,
  optional_ptr<const Identifier> name) {
  auto lock = LockContext();
  const auto query = statement->query;
  try {
    return PrepareInternal(lock, std::move(statement), types, name);
  } catch (const std::exception& ex) {
    return std::make_unique<PreparedStatement>(Failed(ex, query));
  }
}

std::unique_ptr<PreparedStatement> ClientContext::Prepare(
  std::string_view query, ParameterTypes types) {
  auto lock = LockContext();
  try {
    InitialCleanup(lock);
    return PrepareInternal(lock, ParseStatement(query), types, nullptr);
  } catch (const std::exception& ex) {
    return std::make_unique<PreparedStatement>(Failed(ex, query));
  }
}

std::shared_ptr<PreparedStatementEntry>
ClientContext::RegisterPreparedStatement(
  const Identifier& name, std::unique_ptr<SQLStatement> statement) {
  auto lock = LockContext();
  return AddUnplanned(name, std::move(statement));
}

void ClientContext::RemovePreparedStatement(std::string_view name) {
  auto lock = LockContext();
  prepared_statements.erase(name);
}

bool ClientContext::HidesSecrets() const {
  if (access_scope) {
    return access_scope->role && !access_scope->role->superuser;
  }
  const auto properties = ActiveStatementProperties();
  return properties && properties->hide_secrets;
}

sdb::catalog::SecretsOf ClientContext::SecretsFor(std::string_view path) const {
  if (HidesSecrets()) {
    return sdb::catalog::SecretsOf::Nobody;
  }
  if (access_scope) {
    return access_scope->secrets;
  }
  const auto properties = ActiveStatementProperties();
  if (!properties) {
    return sdb::catalog::SecretsOf::Session;
  }
  const auto stored =
    absl::c_any_of(properties->file_grants, [&](const FileGrant& grant) {
      return grant.secrets == sdb::catalog::SecretsOf::InstanceOnly &&
             Covers(grant.path, path);
    });
  return stored ? sdb::catalog::SecretsOf::InstanceOnly
                : sdb::catalog::SecretsOf::Session;
}

void ClientContext::CheckFileAccess(const std::string& requested,
                                    RoleCapability sufficient) {
  if (OpenerFileSystem::IsClientStream(requested)) {
    return;
  }
  const auto holds = [&](const sdb::catalog::RoleAccess& role) {
    return role.superuser || role.Uses(sufficient);
  };
  if (!access_scope && holds(Role())) {
    return;
  }
  const auto path = irs::Runtime::Get().Config().SanitizeAllowedPath(requested);
  const auto covers = [&](std::string_view granted) {
    return Covers(granted, path);
  };
  const auto granted = [&](const FileGrant& grant) {
    return (grant.capability & sufficient) != RoleCapability::None &&
           covers(grant.path);
  };
  const auto allowed = [&] {
    if (!access_scope) {
      const auto properties = ActiveStatementProperties();
      return (properties &&
              (absl::c_any_of(properties->storage_locations, covers) ||
               absl::c_any_of(properties->file_grants, granted))) ||
             sdb::catalog::MadeRemoteFile(*this, path);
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
        access_scope->secrets == sdb::catalog::SecretsOf::InstanceOnly;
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
      ERR_DETAIL(sufficient == RoleCapability::WriteServerFiles
                   ? "Only roles with privileges of the "
                     "\"pg_write_server_files\" role may write to server files "
                     "and URLs."
                   : "Only roles with privileges of the "
                     "\"pg_read_server_files\" role may read server files and "
                     "URLs."));
  }
}

void ClientContext::InterruptFromSignal() {
  auto expected = ClientInterruptState::NOT_INTERRUPTED;
  interrupt_state.compare_exchange_strong(expected,
                                          ClientInterruptState::INTERRUPTED);
}

void ClientContext::Interrupt() {
  auto expected = ClientInterruptState::NOT_INTERRUPTED;
  if (interrupt_state.compare_exchange_strong(
        expected, ClientInterruptState::INTERRUPTED)) {
    Notify();
    _scheduler_account->interrupts.Interrupt();
  }
}

void ClientContext::Terminate() {
  _terminated = true;
  Interrupt();
}

absl::Mutex& ClientContext::AwaitMutex() { return gAwaitMutex; }

void ClientContext::Notify() { absl::MutexLock wake{gAwaitMutex}; }

void ClientContext::Block(const absl::Condition& ready) {
  TaskScheduler::BlockingScope blocking;
  while (!gAwaitMutex.AwaitWithTimeout(ready, TimeLeft(query_deadline)) ||
         IsInterrupted()) {
    InterruptCheck();
  }
}

bool ClientContext::IsInterrupted() const {
  return interrupt_state.load(std::memory_order_relaxed) ==
         ClientInterruptState::INTERRUPTED;
}

void ClientContext::ClearInterrupt() {
  interrupt_state = ClientInterruptState::NOT_INTERRUPTED;
  _scheduler_account->interrupts.Clear();
  if (_terminated) {
    Interrupt();
  }
}

void ClientContext::SetDeadline(optional_idx deadline) {
  query_deadline = deadline;
  _scheduler_account->interrupts.SetDeadline(deadline);
}

void ClientContext::SuppressInterrupts() {
  interrupt_state = ClientInterruptState::INTERRUPTS_SUPPRESSED;
  SetDeadline({});
}

void ClientContext::InterruptCheck() const {
  if (IsInterrupted()) {
    throw InterruptException();
  }
  if (DeadlinePassed(query_deadline)) {
    throw InterruptException(InterruptException::TIMEOUT_MESSAGE);
  }
}

bool ClientContext::InterruptPending() const {
  return IsInterrupted() || DeadlinePassed(query_deadline);
}

void ClientContext::OutdatePlan() noexcept {
  const auto* plan = _active_query ? _active_query->prepared.get() : nullptr;
  while (plan) {
    if (plan->uses) {
      plan->uses->Outdate();
    }
    const auto* root =
      plan->physical_plan ? &plan->physical_plan->Root() : nullptr;
    plan = root && root->type == PhysicalOperatorType::EXECUTE
             ? downCast<PhysicalExecute>(*root).prepared.get()
             : nullptr;
  }
}

SettingLookupResult ClientContext::TryGetCurrentSetting(std::string_view name,
                                                        Value& result) const {
  if (const auto* option = RuntimeConfig::GetOptionByName(name)) {
    return Settings::Read(*this, *option, result);
  }
  const auto custom = config.custom_settings.find(name);
  if (custom == config.custom_settings.end()) {
    return {};
  }
  result = custom->second.value;
  return {SettingScope::LOCAL};
}

SettingLookupResult ClientContext::TryGetCurrentSetting(
  const sdb::catalog::RunScope* scope, std::string_view name, Value& result) {
  if (const auto* option = RuntimeConfig::GetOptionByName(name)) {
    Settings::CheckRead(sdb::catalog::RunRole(*this, scope), name);
    return Settings::Read(*this, scope, *option, result);
  }
  const auto found = TryGetCurrentSetting(name, result);
  if (uses && found) {
    uses->NoteSetting(name, result);
  }
  return found;
}

SettingLookupResult ClientContext::TryGetFileSetting(std::string_view name,
                                                     Value& result) const {
  const auto* option = RuntimeConfig::GetOptionByName(name);
  if (!option || (option->access.secret && HidesSecrets())) {
    return {};
  }
  return Settings::Read(*this, *option, result);
}

ParserOptions ClientContext::GetParserOptions() {
  return {
    .integer_division = Settings::Get<IntegerDivisionSetting>(*this),
    .context = *this,
  };
}

ClientProperties ClientContext::GetClientProperties() {
  return {
    .time_zone = Settings::Get<"TimeZone", std::string>(*this),
    .arrow_offset_size = Settings::Get<ArrowLargeBufferSizeSetting>(*this)
                           ? ArrowOffsetSize::LARGE
                           : ArrowOffsetSize::REGULAR,
    .arrow_use_list_view = Settings::Get<ArrowOutputListViewSetting>(*this),
    .arrow_lossless_conversion =
      Settings::Get<ArrowLosslessConversionSetting>(*this),
    .arrow_output_version = Settings::Get<ArrowOutputVersionSetting>(*this),
    .client_context = this,
  };
}

}  // namespace duckdb
