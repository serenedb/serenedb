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
#include <absl/cleanup/cleanup.h>

#include <optional>
#include <utility>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "iresearch/utils/system/timeout.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/transactions.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/execution/plan/column_binding_resolver.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/result/collector.hpp"
#include "server/execution/result/sink.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/network/pg/command_tag.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/execute.hpp"
#include "server/parser/statement/explain.hpp"
#include "server/parser/statement/prepare.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/statement/set.hpp"
#include "server/parser/statement/transaction.hpp"
#include "server/parser/tableref/show.hpp"
#include "server/planner/index/expression.hpp"
#include "server/planner/operator/prepare.hpp"
#include "server/planner/plan_verifier.hpp"
#include "server/planner/planner.hpp"
#include "server/remote/files/file_system.hpp"
#include "server/remote/source.hpp"
#include "server/session/active_query_context.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/log_types.hpp"
#include "server/session/parse_iterator.hpp"
#include "server/session/planned_ahead.hpp"
#include "server/session/prepared_statement.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/profiler/query_profiler.hpp"
#include "server/session/result/batched_buffered_data.hpp"
#include "server/session/result/format.hpp"
#include "server/session/result/simple_buffered_data.hpp"
#include "server/session/settings/settings.hpp"
#include "server/storage/store.hpp"

namespace sdb {
namespace {

bool IsExplainAnalyze(const duckdb::SQLStatement& statement) {
  return statement.type == duckdb::StatementType::EXPLAIN_STATEMENT &&
         irs::utils::downCast<duckdb::ExplainStatement>(statement)
             .explain_type == duckdb::ExplainType::EXPLAIN_ANALYZE;
}

bool ShowsSetting(const duckdb::QueryNode& node) {
  if (node.type != duckdb::QueryNodeType::SELECT_NODE) {
    return false;
  }
  const auto& from = irs::utils::downCast<duckdb::SelectNode>(node).from_table;
  return from && from->type == duckdb::TableReferenceType::SHOW_REF &&
         irs::utils::downCast<duckdb::ShowRef>(*from).show_type ==
           duckdb::ShowType::SHOW;
}

bool IsQuery(const duckdb::SQLStatement& statement) {
  switch (statement.type) {
    case duckdb::StatementType::SELECT_STATEMENT:
      return !ShowsSetting(
        *irs::utils::downCast<duckdb::SelectStatement>(statement).node);
    case duckdb::StatementType::SET_STATEMENT: {
      const auto& set = irs::utils::downCast<duckdb::SetStatement>(statement);
      return set.scope == duckdb::SetScope::VARIABLE &&
             set.set_type == duckdb::SetType::SET;
    }
    case duckdb::StatementType::SET_CONSTRAINTS_STATEMENT:
    case duckdb::StatementType::VARIABLE_SET_STATEMENT:
    case duckdb::StatementType::PRAGMA_STATEMENT:
    case duckdb::StatementType::PREPARE_STATEMENT:
    case duckdb::StatementType::DEALLOCATE_STATEMENT:
    case duckdb::StatementType::DISCARD_STATEMENT:
    case duckdb::StatementType::USE_STATEMENT:
    case duckdb::StatementType::CHECKPOINT_STATEMENT:
      return false;
    default:
      return true;
  }
}

bool PreparesTransaction(const duckdb::SQLStatement& statement) {
  return statement.type == duckdb::StatementType::PREPARE_STATEMENT &&
         irs::utils::downCast<duckdb::PrepareStatement>(statement)
             .statement->type == duckdb::StatementType::TRANSACTION_STATEMENT;
}

const duckdb::identifier_map_t<duckdb::BoundParameterData>& ArgumentsOf(
  const duckdb::QueryParameters& parameters) {
  static const duckdb::identifier_map_t<duckdb::BoundParameterData> kNone;
  return parameters.statement_args ? *parameters.statement_args : kNone;
}

void CheckFormat(const duckdb::QueryParameters& parameters) {
  if (!parameters.format) {
    return;
  }
  if (!parameters.format->Is<duckdb::ChunkFormat>()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("A result format cannot be combined with a custom "
                            "result collector"));
  }
  if (irs::utils::downCast<duckdb::ChunkFormat>(*parameters.format)
        .MemoryType() == duckdb::QueryResultMemoryType::BUFFER_MANAGED) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("A buffer-managed result cannot be combined with a "
                            "custom result collector"));
  }
}

}  // namespace

void ConnectionContext::ThrowAborted() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_IN_FAILED_SQL_TRANSACTION),
                  ERR_MSG("current transaction is aborted, commands ignored "
                          "until end of transaction block"));
}

void ConnectionContext::ThrowSeveralStatements() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("cannot insert multiple commands into a prepared "
                          "statement"));
}

void ConnectionContext::ThrowPreparedExists(std::string_view name) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_PSTATEMENT),
                  ERR_MSG("prepared statement \"", name, "\" already exists"));
}

void ConnectionContext::ThrowPreparedMissing(std::string_view name) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_SQL_STATEMENT_NAME),
                  ERR_MSG("prepared statement \"", name, "\" does not exist"));
}

const duckdb::SQLStatement& ConnectionContext::ExecutedBy(
  const duckdb::SQLStatement& statement) const {
  const auto* executed = &statement;
  while (executed->type == duckdb::StatementType::EXECUTE_STATEMENT) {
    const auto entry = prepared_statements.find(
      irs::utils::downCast<duckdb::ExecuteStatement>(*executed).name);
    if (entry == prepared_statements.end()) {
      break;
    }
    executed = entry->second->plan->unbound_statement.get();
  }
  return *executed;
}

catalog::Isolation ConnectionContext::SupportedIsolation(
  duckdb::TransactionIsolationLevel level) {
  switch (level) {
    case duckdb::TransactionIsolationLevel::READ_UNCOMMITTED:
      return catalog::Isolation::ReadUncommitted;
    case duckdb::TransactionIsolationLevel::READ_COMMITTED:
      return catalog::Isolation::ReadCommitted;
    case duckdb::TransactionIsolationLevel::REPEATABLE_READ:
      return catalog::Isolation::RepeatableRead;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("transaction isolation level \"", magic_enum::enum_name(level),
                "\" is not supported"),
        ERR_HINT("Available values: repeatable read, read committed, read "
                 "uncommitted."));
  }
}

void ConnectionContext::EnsureTransaction() {
  if (!_session->HasTransaction() && !_session->Aborted()) {
    _session
      ->Begin(
        SupportedIsolation(
          duckdb::Settings::Get<duckdb::DefaultTransactionIsolationSetting>(
            *this)),
        duckdb::Settings::Get<duckdb::DefaultTransactionReadOnlySetting>(*this))
      .SetDeferrable(
        duckdb::Settings::Get<duckdb::DefaultTransactionDeferrableSetting>(
          *this));
  }
}

void ConnectionContext::SetIsolation(catalog::Isolation isolation) {
  auto& transaction = Transaction();
  if (transaction.HadQuery() && transaction.GetIsolation() != isolation) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
      ERR_MSG(
        "SET TRANSACTION ISOLATION LEVEL must be called before any query"));
  }
  transaction.SetIsolation(isolation);
}

void ConnectionContext::SetReadOnly(bool on) {
  auto& transaction = Transaction();
  if (transaction.HadQuery() && transaction.ReadOnly() && !on) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
      ERR_MSG("transaction read-write mode must be set before any query"));
  }
  transaction.SetReadOnly(on);
}

void ConnectionContext::SetDeferrable(bool on) {
  auto& transaction = Transaction();
  if (transaction.HadQuery()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
                    ERR_MSG("SET TRANSACTION [NOT] DEFERRABLE must be called "
                            "before any query"));
  }
  transaction.SetDeferrable(on);
}

void ConnectionContext::BeginBlock(const duckdb::TransactionInfo& info) {
  if (_session->Aborted()) {
    ThrowAborted();
  }
  if (!_session->AutoCommit() && !_session->InImplicitBlock()) {
    WarnUser("there is already a transaction in progress",
             ERRCODE_ACTIVE_SQL_TRANSACTION);
    return;
  }
  const auto isolation =
    info.isolation_level ==
        duckdb::TransactionIsolationLevel::TRANSACTION_DEFAULT_ISOLATION
      ? std::nullopt
      : std::optional{SupportedIsolation(info.isolation_level)};
  EnsureTransaction();
  if (isolation) {
    SetIsolation(*isolation);
  }
  if (info.modifier !=
      duckdb::TransactionModifierType::TRANSACTION_DEFAULT_MODIFIER) {
    SetReadOnly(info.modifier ==
                duckdb::TransactionModifierType::TRANSACTION_READ_ONLY);
  }
  if (info.deferrable) {
    SetDeferrable(*info.deferrable);
  }
  _session->SetAutoCommit(false);
}

void ConnectionContext::EndBlock(const duckdb::TransactionInfo& info) {
  const bool commit = info.type == duckdb::TransactionType::COMMIT;
  if (_session->AutoCommit() || _session->InImplicitBlock()) {
    if (info.chain) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION),
                      ERR_MSG(commit ? "COMMIT" : "ROLLBACK",
                              " AND CHAIN can only be used in transaction "
                              "blocks"));
    }
    WarnUser("there is no transaction in progress",
             ERRCODE_NO_ACTIVE_SQL_TRANSACTION);
  }
  if (!commit || _session->Aborted()) {
    _session->Rollback(*this);
  } else {
    _session->Commit(*this);
    SuppressInterrupts();
  }
  if (info.chain) {
    _session->Chain();
  }
}

void ConnectionContext::ExecuteTransaction(
  const duckdb::TransactionInfo& info) {
  switch (info.type) {
    case duckdb::TransactionType::BEGIN_TRANSACTION:
      return BeginBlock(info);
    case duckdb::TransactionType::COMMIT:
    case duckdb::TransactionType::ROLLBACK:
      return EndBlock(info);
    case duckdb::TransactionType::INVALID:
      SDB_UNREACHABLE();
  }
}

void ConnectionContext::EndTransaction(QueryEnd end) {
  if (!_session->HasTransaction()) {
    return;
  }
  if (!_session->AutoCommit()) {
    if (end == QueryEnd::Failed) {
      _session->Abort(*this);
    }
  } else if (end == QueryEnd::Finished) {
    _session->Commit(*this);
  } else {
    _session->Rollback(*this);
  }
}

irs::pg::SqlErrorData ConnectionContext::Failed(const std::exception& ex,
                                                std::string_view query) {
  auto error = irs::pg::ToSqlError(ex);
  if (!_active_query) {
    EndTransaction(QueryEnd::Failed);
  }
  ProcessError(error, query);
  return error;
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::EmptyResult(
  duckdb::StatementType type) {
  duckdb::StatementProperties properties;
  properties.return_type = duckdb::StatementReturnType::NOTHING;
  return std::make_unique<duckdb::QueryResult>(
    type, std::move(properties), std::vector<duckdb::Identifier>{},
    std::make_unique<duckdb::ColumnDataCollection>(
      duckdb::Allocator::DefaultAllocator()));
}

void ConnectionContext::StartDeadline() {
  auto deadline = caller_deadline;
  const auto max_execution_time =
    duckdb::Settings::Get<duckdb::MaxExecutionTimeSetting>(*this);
  if (max_execution_time > 0) {
    const auto limit =
      irs::BoundedTimeout(absl::Milliseconds(max_execution_time));
    const auto own = duckdb::NumericCast<duckdb::idx_t>(
      duckdb::TimePoint::Now() + duckdb::TimePoint::FromNanos(limit.count()));
    if (!deadline.IsValid() || own < deadline.GetIndex()) {
      deadline = own;
    }
  }
  SetDeadline(deadline);
}

void ConnectionContext::StartQuery(std::string_view query,
                                   bool failure_keeps_block) {
  SDB_ASSERT(!_active_query);
  _active_query = std::make_unique<duckdb::ActiveQueryContext>();
  _active_query->query = query;
  _active_query->failure_keeps_block = failure_keeps_block;
  {
    absl::MutexLock lock{_query_progress_lock};
    _query_progress.Initialize();
  }
  StartDeadline();
  OnQueryBegin();
  InterruptCheck();
  logger->Flush();
  _active_query->number = catalog::Transactions::Get().NextQuery();
  logger = irs::Runtime::Get().Logs().CreateLogger({
    .scope = duckdb::LogContextScope::CONNECTION,
    .connection_id = _session->Number(),
    .transaction_id = _session->HasTransaction()
                        ? duckdb::optional_idx{_session->Active().Id()}
                        : duckdb::optional_idx{},
    .query_id = _active_query->number,
  });
  DUCKDB_LOG(*this, duckdb::QueryLogType, _active_query->query);
}

void ConnectionContext::ResumeQuery(bool failure_keeps_block) {
  auto lock = LockContext();
  ClearInterrupt();
  if (_active_query) {
    _active_query->failure_keeps_block = failure_keeps_block;
    StartDeadline();
  }
}

irs::pg::SqlErrorData ConnectionContext::EndQuery(QueryEnd end) {
  if (end == QueryEnd::Failed && _active_query->failure_keeps_block) {
    end = QueryEnd::Abandoned;
  }
  if (_active_query->executor) {
    _active_query->executor->CancelTasks();
  }
  irs::pg::SqlErrorData error;
  if (end != QueryEnd::Failed && _session->HasTransaction()) {
    try {
      _session->Active().EndStatement(*this);
    } catch (const std::exception& ex) {
      error = irs::pg::ToSqlError(ex);
      ProcessError(error, _active_query->query);
      end = QueryEnd::Failed;
    }
  }
  StopReadingProgress();
  _active_query->progress_bar.reset();
  const auto query = std::move(_active_query->query);
  _active_query.reset();
  SetDeadline({});
  try {
    EndTransaction(end);
  } catch (const std::exception& ex) {
    error = irs::pg::ToSqlError(ex);
    ProcessError(error, query);
  }
  FinishQuery(error);
  return error;
}

void ConnectionContext::FinishQuery(irs::pg::SqlErrorData& error) {
  {
    absl::MutexLock lock{_query_progress_lock};
    _query_progress.Initialize();
  }
  try {
    profiler->EndQuery();
  } catch (const std::exception& ex) {
    if (!error.errcode) {
      error = irs::pg::ToSqlError(ex);
    }
  }
  logger->Flush();
  logger = _session_logger;
  if (!_planned_ahead) {
    ForgetRemoteFiles();
  }
  OnQueryEnd();
}

void ConnectionContext::ForgetRemoteFiles() noexcept {
  if (auto* http = http_state.TryGet()) {
    http->QueryEnd();
  }
}

void ConnectionContext::CleanupInternal(ConnectionLock& lock,
                                        duckdb::BaseQueryResult* result) {
  if (!_active_query) {
    return;
  }
  if (auto* executor = _active_query->executor.get()) {
    if (const auto buffer = executor->GetResultBuffer()) {
      profiler->SetStreamingPeakBufferSize(buffer->PeakStreamingBytes());
    }
    executor->CancelTasks();
  }
  if (!result) {
    EndQuery(QueryEnd::Abandoned);
  } else if (result->HasError()) {
    EndQuery(QueryEnd::Failed);
  } else {
    result->SetError(EndQuery(QueryEnd::Finished));
  }
}

void ConnectionContext::InitialCleanup(ConnectionLock& lock) {
  CleanupInternal(lock);
  ClearInterrupt();
}

duckdb::Executor& ConnectionContext::GetExecutor() {
  SDB_ASSERT(_active_query && _active_query->executor);
  return *_active_query->executor;
}

std::string_view ConnectionContext::GetCurrentQuery() const {
  if (!_active_query) {
    return {};
  }
  return _active_query->query;
}

uint64_t ConnectionContext::CurrentQueryNumber() const {
  return _active_query ? _active_query->number : 0;
}

bool ConnectionContext::IsExecuting() const noexcept {
  return !planned_properties && _active_query && _active_query->prepared;
}

duckdb::optional_ptr<const duckdb::StatementProperties>
ConnectionContext::ActiveStatementProperties() const {
  return IsExecuting() ? &_active_query->prepared->properties
                       : planned_properties;
}

duckdb::StatementType ConnectionContext::ActiveStatementType() const {
  return _active_query && _active_query->prepared
           ? _active_query->prepared->statement_type
           : duckdb::StatementType::INVALID_STATEMENT;
}

bool ConnectionContext::IsActiveResult(ConnectionLock& lock,
                                       duckdb::BaseQueryResult& result) {
  return _active_query && _active_query->IsOpenResult(result);
}

std::shared_ptr<const duckdb::PreparedStatementData>
ConnectionContext::StatementOf(const duckdb::BaseQueryResult& result) const {
  return _active_query && _active_query->IsOpenResult(result)
           ? _active_query->prepared
           : nullptr;
}

std::shared_ptr<duckdb::PreparedStatementData> ConnectionContext::Plan(
  std::unique_ptr<duckdb::SQLStatement> statement,
  const duckdb::QueryParameters& parameters) {
  auto prepared =
    std::make_shared<duckdb::PreparedStatementData>(statement->type);
  duckdb::Planner planner{*this};
  for (const auto& [name, value] : ArgumentsOf(parameters)) {
    planner.parameter_data.emplace(name, value);
  }
  const absl::Cleanup restore = [&, outer = SwapUses(nullptr)] {
    SwapUses(outer);
  };
  {
    auto timer = profiler->StartTimer<duckdb::MetricPlannerTotalTime>();
    planner.CreatePlan(std::move(statement));
  }
  const PlanningGuard planning{*this, planner.properties};
  if (planner.properties.bound_all_parameters) {
    OnShownPlan(*planner.binder, *planner.plan, *prepared);
    if (planner.plan->type == duckdb::LogicalOperatorType::LOGICAL_PREPARE) {
      auto& prepare =
        irs::utils::downCast<duckdb::LogicalPrepare>(*planner.plan);
      const auto& unplanned = *prepare.prepared;
      std::unique_ptr<duckdb::LogicalOperator> plan;
      if (unplanned.properties.always_require_rebind &&
          !prepare.children.empty()) {
        plan = std::move(prepare.children.front());
        prepare.children.clear();
      }
      PlanAhead({
        .statement = prepare.prepared,
        .planned_at = unplanned.uses->PlannedAt(),
        .binder = planner.binder,
        .plan = std::move(plan),
      });
    }
    planner.Optimize();
  }
  prepared->properties = planner.properties;
  prepared->names = std::move(planner.names);
  prepared->types = std::move(planner.types);
  prepared->value_map = std::move(planner.value_map);
  if (!prepared->properties.bound_all_parameters) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Not all parameters were bound"));
  }
  {
    auto timer = profiler->StartTimer<duckdb::MetricPhysicalPlannerTotalTime>();
    prepared->physical_plan =
      duckdb::PhysicalPlanGenerator{*this}.Plan(std::move(planner.plan));
  }
  SwapUses(nullptr);
  duckdb::ReleaseShellResult(*this);
  return prepared;
}

std::shared_ptr<duckdb::PreparedStatementData>
ConnectionContext::CreatePreparedStatement(
  std::unique_ptr<duckdb::SQLStatement> statement,
  const duckdb::QueryParameters& parameters) {
  if (statement->type == duckdb::StatementType::LOGICAL_PLAN_STATEMENT ||
      !catalog::Sources::Get().Any()) {
    return Plan(std::move(statement), parameters);
  }
  try {
    return Plan(statement->Copy(), parameters);
  } catch (const irs::SqlError&) {
    if (!Transaction().AskRemotesAgain()) {
      throw;
    }
  }
  return Plan(std::move(statement), parameters);
}

void ConnectionContext::CheckWrites(
  const duckdb::StatementProperties& properties, std::string_view command) {
  if (!properties.writes) {
    return;
  }
  auto& transaction = Transaction();
  if (transaction.ReadOnly()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
      ERR_MSG("cannot execute ", command, " in a read-only transaction"));
  }
  transaction.WriteTo(*properties.writes);
}

std::shared_ptr<duckdb::BufferedData> ConnectionContext::StartExecutor(
  std::shared_ptr<duckdb::PreparedStatementData> prepared,
  const duckdb::QueryParameters& parameters,
  std::unique_ptr<duckdb::PhysicalOperator> collector) {
  _active_query->prepared = std::move(prepared);
  const auto& statement = *_active_query->prepared;
  StopReadingProgress();
  _active_query->executor = std::make_unique<duckdb::Executor>(*this);
  auto& executor = *_active_query->executor;

  if (config.enable_progress_bar) {
    duckdb::progress_bar_display_create_func_t display = nullptr;
    if (config.print_progress_bar) {
      display = display_create_func
                  ? display_create_func
                  : duckdb::ProgressBar::DefaultProgressBarDisplay;
    }
    _active_query->progress_bar = std::make_unique<duckdb::ProgressBar>(
      executor, duckdb::NumericCast<duckdb::idx_t>(config.wait_time), display);
    _active_query->progress_bar->Start();
    absl::MutexLock lock{_query_progress_lock};
    _query_progress.Restart();
  }

  std::shared_ptr<duckdb::BufferedData> buffer;
  if (!irs::utils::downCast<duckdb::PhysicalResultCollector>(*collector)
         .BuildsOwnResult()) {
    auto& sink = irs::utils::downCast<duckdb::PhysicalResultSink>(*collector);
    duckdb::ResultFormatContext format{statement.types, statement.names,
                                       sink.ordering};
    if (sink.ordering == duckdb::ResultOrdering::BATCH_INDEX_ORDERED) {
      buffer = std::make_shared<duckdb::BatchedBufferedData>(
        *this, duckdb::ResultLifetime::UNDECIDED, std::move(format),
        parameters.format);
    } else {
      buffer = std::make_shared<duckdb::SimpleBufferedData>(
        *this, duckdb::ResultLifetime::UNDECIDED, std::move(format),
        parameters.format);
    }
    if (parameters.result_eagerness == duckdb::ResultEagerness::FORCED ||
        statement.properties.result_eagerness ==
          duckdb::ResultEagerness::FORCED) {
      buffer->Decide(duckdb::ResultLifetime::RETAINED);
    }
    sink.SetResultBuffer(buffer);
  }
  executor.SetResultBuffer(buffer);
  executor.SetCallerDrives(parameters.caller_drives);
  auto& plan = *statement.physical_plan;
  executor.SetDriverOnly(
    statement.properties.parallel_unsafe || plan.IsParallelUnsafe() ||
    absl::c_any_of(plan.FilledTables(), [&](catalog::Oid table) {
      const auto& store = View().Get(table).RunningAs<search::Store>();
      return connector::IsParallelUnsafe(*this,
                                         *store.CurrentLayout()->Config());
    }));
  plan.SeedSamples(random_engine);
  executor.Initialize(std::move(collector));
  SDB_ASSERT(executor.GetTypes() == statement.types);

  if (_active_query->progress_bar &&
      !_active_query->progress_bar->PrintEnabled()) {
    absl::MutexLock lock{_query_progress_lock};
    _read_progress_bar = _active_query->progress_bar.get();
  }
  return buffer;
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::SubmitPlan(
  ConnectionLock& lock, std::shared_ptr<duckdb::PreparedStatementData> prepared,
  const duckdb::QueryParameters& parameters) {
  prepared->Bind(*this, ArgumentsOf(parameters));
  auto collector =
    get_result_collector
      ? get_result_collector(*this, *prepared)
      : duckdb::PhysicalResultCollector::GetResultCollector(*this, *prepared);
  const auto delegating =
    irs::utils::downCast<duckdb::PhysicalResultCollector>(*collector)
      .BuildsOwnResult();
  if (delegating) {
    CheckFormat(parameters);
  }
  auto& statement = *prepared;
  auto types = statement.types;
  auto buffer =
    StartExecutor(std::move(prepared), parameters, std::move(collector));
  auto result = std::make_unique<duckdb::QueryResult>(
    shared_from_this(), statement, std::move(types), std::move(buffer));
  _active_query->SetOpenResult(*result);
  if (delegating && !parameters.caller_drives) {
    result->context.reset();
    if (auto produced = CompleteDelegated(lock, *result)) {
      return produced;
    }
  }
  return result;
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::SubmitTransaction(
  const duckdb::SQLStatement& statement, const duckdb::TransactionInfo& info) {
  std::unique_ptr<duckdb::QueryResult> result;
  try {
    EnsureTransaction();
    StartQuery(statement.query);
    SetDeadline({});
    ExecuteTransaction(info);
    result = EmptyResult(duckdb::StatementType::TRANSACTION_STATEMENT);
  } catch (const std::exception& ex) {
    _active_query.reset();
    result = std::make_unique<duckdb::QueryResult>(Failed(ex, statement.query),
                                                   statement.query);
  }
  _active_query.reset();
  SetDeadline({});
  irs::pg::SqlErrorData error;
  FinishQuery(error);
  if (error.errcode && !result->HasError()) {
    result->SetError(std::move(error));
  }
  return result;
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::SubmitStatement(
  ConnectionLock& lock, std::unique_ptr<duckdb::SQLStatement> statement,
  const duckdb::QueryParameters& parameters) {
  const auto& executed = ExecutedBy(*statement);
  StartReads(executed.query);
  const auto type = executed.type;
  if (type == duckdb::StatementType::TRANSACTION_STATEMENT) {
    return SubmitTransaction(
      *statement,
      irs::utils::downCast<duckdb::TransactionStatement>(executed).info);
  }
  const auto query = statement->query;
  std::unique_ptr<duckdb::QueryResult> result;
  try {
    const bool prepares_transaction = PreparesTransaction(*statement);
    if (_session->Aborted() && !prepares_transaction) {
      ThrowAborted();
    }
    const bool is_query = IsQuery(executed);
    if (is_query) {
      SDB_PARK_ONCE_ON_FAILURE("session_transaction_before_snapshot");
    }
    EnsureTransaction();
    StartQuery(query, parameters.failure_keeps_block);
    if (prepares_transaction) {
      auto& prepare =
        irs::utils::downCast<duckdb::PrepareStatement>(*statement);
      AddUnplanned(prepare.name, std::move(prepare.statement))->from_sql = true;
      result = EmptyResult(type);
      result->SetError(EndQuery(QueryEnd::Finished));
      return result;
    }
    profiler->StartQuery(query, IsExplainAnalyze(executed));
    profiler->AddParserTime(parser_timer);
    parser_timer.Reset();
    Transaction().BeginStatement();
    if (is_query) {
      Transaction().Queried();
    }
    duckdb::PreparedStatement::VerifyParameters(
      ArgumentsOf(parameters), statement->named_param_map, this);
    const auto command = pg::BuildCommandTag(executed, *this).tag;
    auto prepared = CreatePreparedStatement(std::move(statement), parameters);
    CheckWrites(prepared->properties, command);
    result = SubmitPlan(lock, std::move(prepared), parameters);
  } catch (const std::exception& ex) {
    result = std::make_unique<duckdb::QueryResult>(Failed(ex, query), query);
  }
  if (result->HasError() && _active_query) {
    EndQuery(QueryEnd::Failed);
  }
  return result;
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::SubmitInternal(
  ConnectionLock& lock, std::unique_ptr<duckdb::SQLStatement> statement,
  const duckdb::QueryParameters& parameters, bool verify) {
  if (verify) {
    try {
      StatementVerification(lock, statement, parameters);
    } catch (const std::exception& ex) {
      return std::make_unique<duckdb::QueryResult>(Failed(ex, statement->query),
                                                   statement->query);
    }
  }
  return SubmitStatement(lock, std::move(statement), parameters);
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::RunStatement(
  ConnectionLock& lock, std::unique_ptr<duckdb::SQLStatement> statement,
  const duckdb::QueryParameters& parameters, bool verify) {
  auto result = SubmitInternal(lock, std::move(statement), parameters, verify);
  if (!result->HasError()) {
    result->CompleteInternal(lock);
  }
  return result;
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::Query(
  std::unique_ptr<duckdb::SQLStatement> statement,
  duckdb::QueryParameters parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
  return RunStatement(lock, std::move(statement), parameters, true);
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::Query(
  std::unique_ptr<duckdb::SQLStatement> statement,
  std::shared_ptr<duckdb::ResultFormat> format) {
  return Query(std::move(statement),
               duckdb::QueryParameters{.format = std::move(format)});
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::Query(
  std::string_view query, duckdb::QueryParameters parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  profiler->StartQuery(query);
  parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
  std::unique_ptr<duckdb::QueryResult> first;
  duckdb::QueryResult* last = nullptr;
  try {
    duckdb::ParseIterator parser{*this, query};
    if (!parser.Peek()) {
      return EmptyResult(duckdb::StatementType::INVALID_STATEMENT);
    }
    bool more = true;
    while (more) {
      parser.Peek();
      auto statement = parser.GetStatement();
      more = parser.HasMore();
      if (more && !ArgumentsOf(parameters).empty()) {
        ThrowSeveralStatements();
      }
      auto result = RunStatement(lock, std::move(statement), parameters, true);
      if (result->HasError()) {
        ClearInterrupt();
        return result;
      }
      const auto has_rows = [](const duckdb::QueryResult& rows) {
        return rows.GetStatementProperties().return_type ==
               duckdb::StatementReturnType::QUERY_RESULT;
      };
      if (!last || !has_rows(*last)) {
        first = std::move(result);
        last = first.get();
      } else if (has_rows(*result)) {
        last->next = std::move(result);
        last = last->next.get();
      }
    }
  } catch (const std::exception& ex) {
    return std::make_unique<duckdb::QueryResult>(Failed(ex, query), query);
  }
  return first;
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::Submit(
  std::string_view query, const duckdb::QueryParameters& parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  std::unique_ptr<duckdb::SQLStatement> statement;
  try {
    statement = ParseStatement(query);
  } catch (const std::exception& ex) {
    return std::make_unique<duckdb::QueryResult>(Failed(ex, query), query);
  }
  return SubmitInternal(lock, std::move(statement), parameters, true);
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::Submit(
  std::unique_ptr<duckdb::SQLStatement> statement,
  const duckdb::QueryParameters& parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  return SubmitInternal(lock, std::move(statement), parameters, true);
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::RunInternalStatement(
  std::unique_ptr<duckdb::SQLStatement> statement,
  const duckdb::QueryParameters& parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  auto eager = parameters;
  eager.result_eagerness = duckdb::ResultEagerness::FORCED;
  return RunStatement(lock, std::move(statement), eager, false);
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::SubmitInternalStatement(
  std::unique_ptr<duckdb::SQLStatement> statement,
  const duckdb::QueryParameters& parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  return SubmitStatement(lock, std::move(statement), parameters);
}

class ConnectionContext::NestedQuery final {
 public:
  NestedQuery(ConnectionContext& context, std::string query)
    : _context{context},
      _query{std::make_unique<duckdb::ActiveQueryContext>()},
      _profiler{std::make_shared<duckdb::QueryProfiler>(context)} {
    _query->query = std::move(query);
    _query->number = context.CurrentQueryNumber();
    Swap();
  }
  ~NestedQuery() {
    if (auto* executor = _context._active_query->executor.get()) {
      executor->CancelTasks();
    }
    Swap();
  }
  NestedQuery(const NestedQuery&) = delete;
  NestedQuery& operator=(const NestedQuery&) = delete;

 private:
  void Swap() noexcept {
    {
      absl::MutexLock lock{_context._query_progress_lock};
      std::swap(_context._read_progress_bar, _progress_bar);
    }
    std::swap(_context._active_query, _query);
    std::swap(_context.planned_properties, _planned_properties);
    std::swap(_context.profiler, _profiler);
  }

  ConnectionContext& _context;
  std::unique_ptr<duckdb::ActiveQueryContext> _query;
  duckdb::optional_ptr<const duckdb::StatementProperties> _planned_properties;
  std::shared_ptr<duckdb::QueryProfiler> _profiler;
  duckdb::optional_ptr<duckdb::ProgressBar> _progress_bar;
};

void ConnectionContext::RunNested(
  std::unique_ptr<duckdb::SQLStatement> statement) {
  const NestedQuery nested{*this, statement->query};
  const auto command = pg::BuildCommandTag(*statement, *this).tag;
  auto prepared = CreatePreparedStatement(std::move(statement), {});
  CheckWrites(prepared->properties, command);
  RunToEnd(std::move(prepared));
  Transaction().EndStatement(*this);
}

std::shared_ptr<const duckdb::PreparedStatementData>
ConnectionContext::DescribeExecution(
  std::unique_ptr<duckdb::SQLStatement> execute,
  std::shared_ptr<const duckdb::PreparedStatementData> statement) {
  auto bound = std::make_shared<duckdb::PreparedStatementData>(execute->type);
  RunFunctionInTransaction([&] {
    StartReads(execute->query);
    const NestedQuery nested{*this, execute->query};
    const absl::Cleanup end_deadline = [&, outer = Deadline()] {
      SetDeadline(outer);
    };
    StartDeadline();
    catalog::PlanUses::Numbers planned_at{*this};
    duckdb::Planner planner{*this};
    planner.CreatePlan(std::move(execute));
    if (planner.plan) {
      OnShownPlan(*planner.binder, *planner.plan, *bound);
    }
    if (statement) {
      planner.binder->Reads().found.clear();
      PlanAhead({
        .statement = std::move(statement),
        .planned_at = std::move(planned_at),
        .binder = planner.binder,
        .plan = std::move(planner.plan),
      });
    }
    bound->names = std::move(planner.names);
    bound->types = std::move(planner.types);
    bound->properties = planner.properties;
  });
  return bound;
}

std::unique_ptr<duckdb::LogicalOperator> ConnectionContext::ExtractPlan(
  std::string_view query) {
  auto statement = ParseStatement(query);
  std::unique_ptr<duckdb::LogicalOperator> plan;
  RunFunctionInTransaction([&] {
    const NestedQuery nested{*this, statement->query};
    duckdb::Planner planner{*this};
    planner.CreatePlan(std::move(statement));
    duckdb::Optimizer optimizer{*planner.binder, *this};
    plan = optimizer.Optimize(std::move(planner.plan));
    duckdb::LogicalPlanVerifier::Verify(*plan);
    duckdb::ColumnBindingResolver{}.VisitOperator(*plan);
    plan->ResolveOperatorTypes();
  });
  return plan;
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::RunBound(
  duckdb::Binder& binder, duckdb::BoundStatement statement) {
  binder.CheckPrivileges();
  const NestedQuery nested{*this, std::string{GetCurrentQuery()}};
  auto prepared = std::make_shared<duckdb::PreparedStatementData>(
    duckdb::StatementType::SELECT_STATEMENT);
  {
    const PlanningGuard planning{*this, binder.GetStatementProperties()};
    auto plan = duckdb::Planner::Decorrelate(binder, std::move(statement.plan));
    duckdb::Optimizer optimizer{binder, *this};
    plan = duckdb::Settings::Get<duckdb::EnableOptimizerSetting>(*this)
             ? optimizer.Optimize(std::move(plan))
             : optimizer.LowerMandatoryAggregateRewrites(std::move(plan));
    prepared->names = std::move(statement.names);
    prepared->types = std::move(statement.types);
    prepared->properties = binder.GetStatementProperties();
    prepared->physical_plan =
      duckdb::PhysicalPlanGenerator{*this}.Plan(std::move(plan));
  }
  RunToEnd(std::move(prepared));
  return GetExecutor().GetResult();
}

void ConnectionContext::RunToEnd(
  std::shared_ptr<duckdb::PreparedStatementData> prepared) {
  duckdb::QueryParameters parameters;
  parameters.format = duckdb::ChunkFormat::BufferManaged();
  parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
  prepared->Bind(*this, ArgumentsOf(parameters));
  auto collector =
    duckdb::PhysicalResultCollector::GetResultCollector(*this, *prepared);
  StartExecutor(std::move(prepared), parameters, std::move(collector));
  auto& executor = GetExecutor();
  for (auto state = executor.ExecuteTask(); !duckdb::IsTerminal(state);
       state = executor.ExecuteTask()) {
    if (state == duckdb::QueryResultState::BLOCKED ||
        state == duckdb::QueryResultState::NO_TASKS_AVAILABLE) {
      executor.WaitForTask();
    }
  }
}

void ConnectionContext::RunTransaction(const duckdb::TransactionInfo& info) {
  auto lock = LockContext();
  InitialCleanup(lock);
  ExecuteTransaction(info);
}

void ConnectionContext::CommitImplicitBlock() {
  auto lock = LockContext();
  InitialCleanup(lock);
  if (_session->InImplicitBlock()) {
    _session->Commit(*this);
  }
}

void ConnectionContext::FailBlock() {
  auto lock = LockContext();
  CleanupInternal(lock);
  if (_session->InImplicitBlock()) {
    _session->Rollback(*this);
  } else if (!_session->AutoCommit() && !_session->Aborted()) {
    _session->Abort(*this);
  }
}

void ConnectionContext::RunFunctionInTransaction(
  absl::FunctionRef<void()> function) {
  auto lock = LockContext();
  if (_session->Aborted()) {
    ThrowAborted();
  }
  if (_active_query) {
    function();
    return;
  }
  ClearInterrupt();
  EnsureTransaction();
  absl::Cleanup fail = [&] { EndTransaction(QueryEnd::Failed); };
  Transaction().BeginStatement();
  function();
  Transaction().EndStatement(*this);
  std::move(fail).Cancel();
  EndTransaction(QueryEnd::Finished);
}

std::unique_ptr<duckdb::QueryResult> ConnectionContext::CompleteDelegated(
  ConnectionLock& lock, duckdb::QueryResult& result) {
  for (auto state = ExecuteTaskInternal(lock, result);
       !duckdb::IsObservable(state);
       state = ExecuteTaskInternal(lock, result)) {
    if (state == duckdb::QueryResultState::BLOCKED ||
        state == duckdb::QueryResultState::NO_TASKS_AVAILABLE) {
      WaitForTask(lock, result);
    }
  }
  if (result.HasError()) {
    return nullptr;
  }
  auto& executor = GetExecutor();
  auto produced = executor.GetResult();
  if (executor.HasStreamingResultCollector()) {
    _active_query->SetOpenResult(*produced);
  } else {
    CleanupInternal(lock, produced.get());
  }
  return produced;
}

void ConnectionContext::WaitForTask(ConnectionLock& lock,
                                    duckdb::BaseQueryResult& result) {
  auto& executor = GetExecutor();
  if (!executor.HasTaskInProgress()) {
    executor.WaitForTask();
  }
}

duckdb::QueryResultState ConnectionContext::ExecuteTaskInternal(
  ConnectionLock& lock, duckdb::BaseQueryResult& result,
  std::function<void()> on_reschedule) {
  SDB_ASSERT(IsActiveResult(lock, result));
  auto& executor = GetExecutor();
  if (IsInterrupted() && !executor.HasError()) {
    return FailQuery(result, SQL_ERROR_DATA(ERR_CODE(ERRCODE_QUERY_CANCELED),
                                            ERR_MSG(irs::pg::kCanceledByUser)));
  }
  try {
    const auto state = executor.ExecuteTask(std::move(on_reschedule));
    if (state == duckdb::QueryResultState::BLOCKED ||
        state == duckdb::QueryResultState::NO_TASKS_AVAILABLE) {
      InterruptCheck();
    }
    UpdateProgress(state);
    return state;
  } catch (const std::exception& ex) {
    return FailQuery(result, irs::pg::ToSqlError(ex));
  }
}

duckdb::QueryResultState ConnectionContext::FailQuery(
  duckdb::BaseQueryResult& result, irs::pg::SqlErrorData error) {
  if (error.errcode == ERRCODE_QUERY_CANCELED && GetExecutor().HasError()) {
    error = GetExecutor().GetError();
  }
  ProcessError(error, _active_query->query);
  result.SetError(std::move(error), _active_query->query);
  EndQuery(QueryEnd::Failed);
  return duckdb::QueryResultState::EXECUTION_ERROR;
}

void ConnectionContext::UpdateProgress(duckdb::QueryResultState state) {
  auto* bar = _active_query->progress_bar.get();
  if (!bar || !bar->PrintEnabled()) {
    return;
  }
  bar->Update(duckdb::IsObservable(state));
  const auto progress = bar->GetDetailedQueryProgress();
  absl::MutexLock lock{_query_progress_lock};
  _query_progress = progress;
}

void ConnectionContext::StopReadingProgress() {
  absl::MutexLock lock{_query_progress_lock};
  _read_progress_bar = nullptr;
}

}  // namespace sdb
