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

#include "catalog/plan_uses.h"
#include "catalog/session.h"
#include "catalog/source.h"
#include "catalog/transaction.h"
#include "catalog/transactions.h"
#include "iresearch/common/time_point.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/execution/executor.hpp"
#include "iresearch/execution/operator/helper/physical_result_collector.hpp"
#include "iresearch/execution/operator/helper/physical_result_sink.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/logging/log_type.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/active_query_context.hpp"
#include "iresearch/main/buffered_data/batched_buffered_data.hpp"
#include "iresearch/main/buffered_data/simple_buffered_data.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/parse_iterator.hpp"
#include "iresearch/main/prepared_statement.hpp"
#include "iresearch/main/prepared_statement_data.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/result_format.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/execute_statement.hpp"
#include "iresearch/parser/statement/explain_statement.hpp"
#include "iresearch/parser/statement/prepare_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/statement/transaction_statement.hpp"
#include "iresearch/planner/planner.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

bool IsExplainAnalyze(const SQLStatement& statement) {
  return statement.type == StatementType::EXPLAIN_STATEMENT &&
         statement.Cast<ExplainStatement>().explain_type ==
           ExplainType::EXPLAIN_ANALYZE;
}

bool IsQuery(const SQLStatement& statement) {
  switch (statement.type) {
    case StatementType::SELECT_STATEMENT: {
      const auto& node = *statement.Cast<SelectStatement>().node;
      if (node.type != QueryNodeType::SELECT_NODE) {
        return true;
      }
      const auto& from = node.Cast<SelectNode>().from_table;
      return from && from->type != TableReferenceType::EMPTY_FROM &&
             from->type != TableReferenceType::SHOW_REF;
    }
    case StatementType::SET_STATEMENT:
    case StatementType::VARIABLE_SET_STATEMENT:
    case StatementType::PRAGMA_STATEMENT:
    case StatementType::PREPARE_STATEMENT:
    case StatementType::DEALLOCATE_STATEMENT:
    case StatementType::DISCARD_STATEMENT:
    case StatementType::USE_STATEMENT:
    case StatementType::CHECKPOINT_STATEMENT:
      return false;
    default:
      return true;
  }
}

const identifier_map_t<BoundParameterData>& ArgumentsOf(
  const QueryParameters& parameters) {
  static const identifier_map_t<BoundParameterData> kNone;
  return parameters.statement_args ? *parameters.statement_args : kNone;
}

void CheckFormat(const QueryParameters& parameters) {
  if (!parameters.format) {
    return;
  }
  if (!parameters.format->Is<ChunkFormat>()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("A result format cannot be combined with a custom "
                            "result collector"));
  }
  if (parameters.format->Cast<ChunkFormat>().MemoryType() ==
      QueryResultMemoryType::BUFFER_MANAGED) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("A buffer-managed result cannot be combined with a "
                            "custom result collector"));
  }
}

}  // namespace

void ClientContext::ThrowAborted() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_IN_FAILED_SQL_TRANSACTION),
                  ERR_MSG("current transaction is aborted, commands ignored "
                          "until end of transaction block"));
}

void ClientContext::ThrowSeveralStatements() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("cannot insert multiple commands into a prepared "
                          "statement"));
}

void ClientContext::ThrowPreparedExists(std::string_view name) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_PSTATEMENT),
                  ERR_MSG("prepared statement \"", name, "\" already exists"));
}

void ClientContext::ThrowPreparedMissing(std::string_view name) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_SQL_STATEMENT_NAME),
                  ERR_MSG("prepared statement \"", name, "\" does not exist"));
}

const SQLStatement& ClientContext::ExecutedBy(
  const SQLStatement& statement) const {
  if (statement.type != StatementType::EXECUTE_STATEMENT) {
    return statement;
  }
  const auto& statements = client_data->prepared_statements;
  const auto entry = statements.find(statement.Cast<ExecuteStatement>().name);
  return entry == statements.end() ? statement
                                   : *entry->second->plan->unbound_statement;
}

sdb::catalog::Isolation ClientContext::SupportedIsolation(
  TransactionIsolationLevel level) {
  switch (level) {
    case TransactionIsolationLevel::READ_COMMITTED:
      return sdb::catalog::Isolation::ReadCommitted;
    case TransactionIsolationLevel::REPEATABLE_READ:
      return sdb::catalog::Isolation::RepeatableRead;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("transaction isolation level \"", magic_enum::enum_name(level),
                "\" is not supported"),
        ERR_HINT("Available values: repeatable read, read committed."));
  }
}

void ClientContext::EnsureTransaction() {
  if (!_session->HasTransaction()) {
    _session->Begin(
      *this,
      SupportedIsolation(Settings::Get<DefaultTransactionIsolationSetting>(*this)),
      Settings::Get<DefaultTransactionReadOnlySetting>(*this));
  }
}

void ClientContext::SetIsolation(sdb::catalog::Isolation isolation) {
  auto& transaction = Transaction();
  if (transaction.HadQuery() && transaction.GetIsolation() != isolation) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
      ERR_MSG(
        "SET TRANSACTION ISOLATION LEVEL must be called before any query"));
  }
  transaction.SetIsolation(isolation);
}

void ClientContext::BeginBlock(const TransactionInfo& info) {
  if (_session->Aborted()) {
    ThrowAborted();
  }
  if (!_session->AutoCommit() && !_session->InImplicitBlock()) {
    WarnUser("there is already a transaction in progress",
             "ACTIVE_SQL_TRANSACTION");
    return;
  }
  const auto isolation =
    info.isolation_level ==
        TransactionIsolationLevel::TRANSACTION_DEFAULT_ISOLATION
      ? std::nullopt
      : std::optional{SupportedIsolation(info.isolation_level)};
  EnsureTransaction();
  if (isolation) {
    SetIsolation(*isolation);
  }
  if (info.modifier != TransactionModifierType::TRANSACTION_DEFAULT_MODIFIER) {
    const bool read_only =
      info.modifier == TransactionModifierType::TRANSACTION_READ_ONLY;
    auto& transaction = Transaction();
    if (transaction.HadQuery() && transaction.ReadOnly() && !read_only) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
        ERR_MSG("transaction read-write mode must be set before any query"));
    }
    transaction.SetReadOnly(read_only);
  }
  _session->SetAutoCommit(false);
}

void ClientContext::EndBlock(bool commit) {
  if (_session->AutoCommit() || _session->InImplicitBlock()) {
    WarnUser("there is no transaction in progress",
             "NO_ACTIVE_SQL_TRANSACTION");
  }
  if (_session->AutoCommit()) {
    return;
  }
  if (!commit || _session->Aborted()) {
    _session->Rollback(*this);
    return;
  }
  _session->Commit(*this);
  SuppressInterrupts();
}

void ClientContext::ExecuteTransaction(const TransactionInfo& info) {
  switch (info.type) {
    case TransactionType::BEGIN_TRANSACTION:
      return BeginBlock(info);
    case TransactionType::COMMIT:
      return EndBlock(/*commit=*/true);
    case TransactionType::ROLLBACK:
      return EndBlock(/*commit=*/false);
    case TransactionType::INVALID:
      SDB_UNREACHABLE();
  }
}

void ClientContext::EndTransaction(QueryEnd end) {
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

ErrorData ClientContext::Failed(const std::exception& ex,
                                std::string_view query) {
  ErrorData error{ex};
  if (!_active_query) {
    EndTransaction(QueryEnd::Failed);
  }
  ProcessError(error, query);
  return error;
}

std::unique_ptr<QueryResult> ClientContext::EmptyResult(StatementType type) {
  StatementProperties properties;
  properties.return_type = StatementReturnType::NOTHING;
  return std::make_unique<QueryResult>(
    type, std::move(properties), std::vector<Identifier>{},
    std::make_unique<ColumnDataCollection>(Allocator::DefaultAllocator()),
    GetClientProperties());
}

void ClientContext::StartQuery(std::string_view query) {
  D_ASSERT(!_active_query);
  _active_query = std::make_unique<ActiveQueryContext>();
  _active_query->query = query;
  {
    absl::MutexLock lock{_query_progress_lock};
    _query_progress.Initialize();
  }
  const auto max_execution_time = Settings::Get<MaxExecutionTimeSetting>(*this);
  if (max_execution_time > 0) {
    query_deadline = NumericCast<idx_t>(
      TimePoint::Now() + TimePoint::FromNanos(max_execution_time * 1'000'000));
  } else {
    query_deadline.SetInvalid();
  }
  for (const auto& state : registered_state->States()) {
    state->QueryBegin(*this);
  }
  OnQueryBegin();
  logger->Flush();
  _active_query->number = sdb::catalog::Transactions::Get().NextQuery();
  logger = irs::Runtime::Get().Logs().CreateLogger({
    .scope = LogContextScope::CONNECTION,
    .connection_id = GetConnectionId(),
    .transaction_id = _session->HasTransaction()
                        ? optional_idx{_session->Active().Id()}
                        : optional_idx{},
    .query_id = _active_query->number,
  });
  DUCKDB_LOG(*this, QueryLogType, _active_query->query);
}

ErrorData ClientContext::EndQuery(QueryEnd end) {
  if (_active_query->executor) {
    _active_query->executor->CancelTasks();
  }
  ErrorData error;
  if (end == QueryEnd::Finished && _session->HasTransaction()) {
    try {
      _session->Active().EndStatement(*this);
    } catch (const std::exception& ex) {
      error = ErrorData{ex};
      ProcessError(error, _active_query->query);
      end = QueryEnd::Failed;
    }
  }
  StopReadingProgress();
  _active_query->progress_bar.reset();
  _active_query.reset();
  query_deadline.SetInvalid();
  try {
    EndTransaction(end);
  } catch (const std::exception& ex) {
    error = ErrorData{ex};
  }
  FinishQuery(error);
  return error;
}

void ClientContext::FinishQuery(ErrorData& error) {
  {
    absl::MutexLock lock{_query_progress_lock};
    _query_progress.Initialize();
  }
  try {
    client_data->profiler->EndQuery();
  } catch (const std::exception& ex) {
    if (!error.HasError()) {
      error = ErrorData{ex};
    }
  }
  logger->Flush();
  logger = _session_logger;
  for (const auto& state : registered_state->States()) {
    state->QueryEnd(*this);
  }
  OnQueryEnd();
}

void ClientContext::CleanupInternal(ClientContextLock& lock,
                                    BaseQueryResult* result) {
  if (!_active_query) {
    return;
  }
  if (auto* executor = _active_query->executor.get()) {
    if (const auto buffer = executor->GetResultBuffer()) {
      QueryProfiler::Get(*this).SetStreamingPeakBufferSize(
        buffer->PeakStreamingBytes());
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

void ClientContext::InitialCleanup(ClientContextLock& lock) {
  CleanupInternal(lock);
  ClearInterrupt();
}

Executor& ClientContext::GetExecutor() {
  D_ASSERT(_active_query && _active_query->executor);
  return *_active_query->executor;
}

std::string_view ClientContext::GetCurrentQuery() const {
  D_ASSERT(_active_query);
  return _active_query->query;
}

uint64_t ClientContext::CurrentQueryNumber() const {
  return _active_query ? _active_query->number : 0;
}

optional_ptr<const StatementProperties>
ClientContext::ActiveStatementProperties() const {
  return _active_query && _active_query->prepared
           ? &_active_query->prepared->properties
           : planned_properties;
}

bool ClientContext::IsActiveResult(ClientContextLock& lock,
                                   BaseQueryResult& result) {
  return _active_query && _active_query->IsOpenResult(result);
}

std::shared_ptr<PreparedStatementData> ClientContext::Plan(
  std::unique_ptr<SQLStatement> statement, const QueryParameters& parameters) {
  auto prepared = std::make_shared<PreparedStatementData>(statement->type);
  auto& profiler = QueryProfiler::Get(*this);
  Planner planner{*this};
  for (const auto& [name, value] : ArgumentsOf(parameters)) {
    planner.parameter_data.emplace(name, value);
  }
  const absl::Cleanup restore = [&, properties = planned_properties,
                                 outer = std::exchange(uses, nullptr)] {
    planned_properties = properties;
    uses = outer;
  };
  {
    auto timer = profiler.StartTimer<MetricPlannerTotalTime>();
    planner.CreatePlan(std::move(statement));
  }
  planned_properties = &planner.properties;
  if (planner.properties.bound_all_parameters) {
    OnBoundPlan(*planner.binder, *planner.plan, *prepared);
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
    auto timer = profiler.StartTimer<MetricPhysicalPlannerTotalTime>();
    prepared->physical_plan =
      PhysicalPlanGenerator{*this}.Plan(std::move(planner.plan));
  }
  if (uses) {
    uses->Finish(*this);
  }
  ReleaseShellResult(*this);
  return prepared;
}

std::shared_ptr<PreparedStatementData> ClientContext::CreatePreparedStatement(
  std::unique_ptr<SQLStatement> statement, const QueryParameters& parameters) {
  if (statement->type == StatementType::LOGICAL_PLAN_STATEMENT ||
      !sdb::catalog::Sources::Get().Any()) {
    return Plan(std::move(statement), parameters);
  }
  try {
    return Plan(statement->Copy(), parameters);
  } catch (const std::exception&) {
    if (!Transaction().AskRemotesAgain()) {
      throw;
    }
  }
  return Plan(std::move(statement), parameters);
}

void ClientContext::CheckWrites(const StatementProperties& properties,
                                StatementType type) {
  if (!properties.writes) {
    return;
  }
  auto& transaction = Transaction();
  if (transaction.ReadOnly()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
                    ERR_MSG("cannot execute ", StatementTypeToString(type),
                            " in a read-only transaction"));
  }
  transaction.WriteTo(*properties.writes);
}

std::shared_ptr<BufferedData> ClientContext::StartExecutor(
  std::shared_ptr<PreparedStatementData> prepared,
  const QueryParameters& parameters, const ClientProperties& properties,
  std::unique_ptr<PhysicalOperator> collector) {
  _active_query->prepared = std::move(prepared);
  const auto& statement = *_active_query->prepared;
  StopReadingProgress();
  _active_query->executor = std::make_unique<Executor>(*this);
  auto& executor = *_active_query->executor;

  if (config.enable_progress_bar) {
    progress_bar_display_create_func_t display = nullptr;
    if (config.print_progress_bar) {
      display = config.display_create_func
                  ? config.display_create_func
                  : ProgressBar::DefaultProgressBarDisplay;
    }
    _active_query->progress_bar = std::make_unique<ProgressBar>(
      executor, NumericCast<idx_t>(config.wait_time), display);
    _active_query->progress_bar->Start();
    absl::MutexLock lock{_query_progress_lock};
    _query_progress.Restart();
  }

  std::shared_ptr<BufferedData> buffer;
  if (!collector->Cast<PhysicalResultCollector>().BuildsOwnResult()) {
    auto& sink = collector->Cast<PhysicalResultSink>();
    ResultFormatContext format{statement.types, statement.names, properties,
                               sink.ordering};
    if (sink.ordering == ResultOrdering::BATCH_INDEX_ORDERED) {
      buffer = std::make_shared<BatchedBufferedData>(
        *this, ResultLifetime::UNDECIDED, std::move(format), parameters.format);
    } else {
      buffer = std::make_shared<SimpleBufferedData>(
        *this, ResultLifetime::UNDECIDED, std::move(format), parameters.format);
    }
    if (parameters.result_eagerness == ResultEagerness::FORCED ||
        statement.properties.result_eagerness == ResultEagerness::FORCED) {
      buffer->Decide(ResultLifetime::RETAINED);
    }
    sink.SetResultBuffer(buffer);
  }
  executor.SetResultBuffer(buffer);
  executor.SetCallerDrives(parameters.caller_drives);
  executor.SetDriverOnly(statement.properties.parallel_unsafe);
  executor.Initialize(std::move(collector));
  D_ASSERT(executor.GetTypes() == statement.types);

  if (_active_query->progress_bar &&
      !_active_query->progress_bar->PrintEnabled()) {
    absl::MutexLock lock{_query_progress_lock};
    _read_progress_bar = _active_query->progress_bar.get();
  }
  return buffer;
}

std::unique_ptr<QueryResult> ClientContext::SubmitPlan(
  ClientContextLock& lock, std::shared_ptr<PreparedStatementData> prepared,
  const QueryParameters& parameters) {
  prepared->Bind(*this, ArgumentsOf(parameters));
  auto collector = config.get_result_collector
                     ? config.get_result_collector(*this, *prepared)
                     : PhysicalResultCollector::GetResultCollector(*this,
                                                                   *prepared);
  const auto delegating =
    collector->Cast<PhysicalResultCollector>().BuildsOwnResult();
  if (delegating) {
    CheckFormat(parameters);
  }
  auto& statement = *prepared;
  auto properties = GetClientProperties();
  auto types = statement.types;
  auto buffer = StartExecutor(std::move(prepared), parameters, properties,
                              std::move(collector));
  auto result = std::make_unique<QueryResult>(
    shared_from_this(), statement, std::move(types), std::move(properties),
    std::move(buffer));
  _active_query->SetOpenResult(*result);
  if (delegating && !parameters.caller_drives) {
    result->context.reset();
    if (auto produced = CompleteDelegated(lock, *result)) {
      return produced;
    }
  }
  return result;
}

std::unique_ptr<QueryResult> ClientContext::SubmitTransaction(
  const SQLStatement& statement, const TransactionInfo& info) {
  std::unique_ptr<QueryResult> result;
  try {
    StartQuery(statement.query);
    ExecuteTransaction(info);
    result = EmptyResult(StatementType::TRANSACTION_STATEMENT);
  } catch (const std::exception& ex) {
    result = std::make_unique<QueryResult>(Failed(ex, statement.query));
  }
  _active_query.reset();
  query_deadline.SetInvalid();
  ErrorData error;
  FinishQuery(error);
  if (error.HasError() && !result->HasError()) {
    result->SetError(std::move(error));
  }
  return result;
}

std::unique_ptr<QueryResult> ClientContext::SubmitStatement(
  ClientContextLock& lock, std::unique_ptr<SQLStatement> statement,
  const QueryParameters& parameters) {
  const auto& executed = ExecutedBy(*statement);
  const auto type = executed.type;
  if (type == StatementType::TRANSACTION_STATEMENT) {
    return SubmitTransaction(*statement,
                             executed.Cast<TransactionStatement>().info);
  }
  const auto query = statement->query;
  std::unique_ptr<QueryResult> result;
  try {
    if (type == StatementType::PREPARE_STATEMENT) {
      auto& prepare = statement->Cast<PrepareStatement>();
      if (prepare.statement->type == StatementType::TRANSACTION_STATEMENT) {
        AddUnplanned(prepare.name, std::move(prepare.statement));
        return EmptyResult(type);
      }
    }
    if (_session->Aborted()) {
      ThrowAborted();
    }
    if (type == StatementType::INVALID_STATEMENT) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot execute prepared statement \"",
                statement->Cast<ExecuteStatement>().name.GetIdentifierName(),
                "\" with EXECUTE"),
        ERR_DETAIL("Only the protocol that prepared it can run it."));
    }
    EnsureTransaction();
    StartQuery(query);
    auto& profiler = QueryProfiler::Get(*this);
    profiler.StartQuery(query, IsExplainAnalyze(executed));
    profiler.AddParserTime(parser_timer);
    parser_timer.Reset();
    Transaction().BeginStatement();
    if (IsQuery(executed)) {
      Transaction().Queried();
    }
    if (!statement->named_param_map.empty()) {
      PreparedStatement::VerifyParameters(ArgumentsOf(parameters),
                                          statement->named_param_map, this);
    }
    auto prepared = CreatePreparedStatement(std::move(statement), parameters);
    CheckWrites(prepared->properties, type);
    result = SubmitPlan(lock, std::move(prepared), parameters);
  } catch (const std::exception& ex) {
    result = std::make_unique<QueryResult>(Failed(ex, query));
  }
  if (result->HasError() && _active_query) {
    EndQuery(parameters.failure_keeps_block ? QueryEnd::Abandoned
                                            : QueryEnd::Failed);
  }
  return result;
}

std::unique_ptr<QueryResult> ClientContext::SubmitInternal(
  ClientContextLock& lock, std::unique_ptr<SQLStatement> statement,
  const QueryParameters& parameters, bool verify) {
  if (verify) {
    try {
      StatementVerification(lock, statement, parameters);
    } catch (const std::exception& ex) {
      return std::make_unique<QueryResult>(Failed(ex, statement->query));
    }
  }
  return SubmitStatement(lock, std::move(statement), parameters);
}

std::unique_ptr<QueryResult> ClientContext::RunStatement(
  ClientContextLock& lock, std::unique_ptr<SQLStatement> statement,
  const QueryParameters& parameters, bool verify) {
  auto result = SubmitInternal(lock, std::move(statement), parameters, verify);
  if (!result->HasError()) {
    result->CompleteInternal(lock);
  }
  return result;
}

std::unique_ptr<QueryResult> ClientContext::Query(
  std::unique_ptr<SQLStatement> statement, QueryParameters parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  parameters.result_eagerness = ResultEagerness::FORCED;
  return RunStatement(lock, std::move(statement), parameters, true);
}

std::unique_ptr<QueryResult> ClientContext::Query(
  std::unique_ptr<SQLStatement> statement,
  std::shared_ptr<ResultFormat> format) {
  return Query(std::move(statement),
               QueryParameters{.format = std::move(format)});
}

std::unique_ptr<QueryResult> ClientContext::Query(std::string_view query,
                                                  QueryParameters parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  QueryProfiler::Get(*this).StartQuery(query);
  parameters.result_eagerness = ResultEagerness::FORCED;
  std::unique_ptr<QueryResult> first;
  QueryResult* last = nullptr;
  try {
    ParseIterator parser{*this, query};
    if (!parser.Peek()) {
      return EmptyResult(StatementType::INVALID_STATEMENT);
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
      const auto has_rows = [](const QueryResult& rows) {
        return rows.GetStatementProperties().return_type ==
               StatementReturnType::QUERY_RESULT;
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
    return std::make_unique<QueryResult>(Failed(ex, query));
  }
  return first;
}

std::unique_ptr<QueryResult> ClientContext::Submit(
  std::string_view query, const QueryParameters& parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  std::unique_ptr<SQLStatement> statement;
  try {
    statement = ParseStatement(query);
  } catch (const std::exception& ex) {
    return std::make_unique<QueryResult>(Failed(ex, query));
  }
  return SubmitInternal(lock, std::move(statement), parameters, true);
}

std::unique_ptr<QueryResult> ClientContext::Submit(
  std::unique_ptr<SQLStatement> statement, const QueryParameters& parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  return SubmitInternal(lock, std::move(statement), parameters, true);
}

std::unique_ptr<QueryResult> ClientContext::RunInternalStatement(
  std::unique_ptr<SQLStatement> statement, const QueryParameters& parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  auto eager = parameters;
  eager.result_eagerness = ResultEagerness::FORCED;
  return RunStatement(lock, std::move(statement), eager, false);
}

std::unique_ptr<QueryResult> ClientContext::SubmitInternalStatement(
  std::unique_ptr<SQLStatement> statement, const QueryParameters& parameters) {
  auto lock = LockContext();
  InitialCleanup(lock);
  return SubmitStatement(lock, std::move(statement), parameters);
}

class ClientContext::NestedQuery final {
 public:
  NestedQuery(ClientContext& context, std::string query)
    : _context{context},
      _query{std::make_unique<ActiveQueryContext>()},
      _profiler{std::make_shared<QueryProfiler>(context)} {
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
    std::swap(_context.client_data->profiler, _profiler);
  }

  ClientContext& _context;
  std::unique_ptr<ActiveQueryContext> _query;
  std::shared_ptr<QueryProfiler> _profiler;
  optional_ptr<ProgressBar> _progress_bar;
};

void ClientContext::RunNested(std::unique_ptr<SQLStatement> statement) {
  const NestedQuery nested{*this, statement->query};
  const auto type = statement->type;
  auto prepared = CreatePreparedStatement(std::move(statement), {});
  CheckWrites(prepared->properties, type);
  RunToEnd(std::move(prepared));
  Transaction().EndStatement(*this);
}

std::unique_ptr<QueryResult> ClientContext::RunBound(Binder& binder,
                                                     BoundStatement statement) {
  const NestedQuery nested{*this, {}};
  Optimizer optimizer{binder, *this};
  auto plan =
    Settings::Get<EnableOptimizerSetting>(*this)
      ? optimizer.Optimize(std::move(statement.plan))
      : optimizer.LowerMandatoryAggregateRewrites(std::move(statement.plan));
  auto prepared =
    std::make_shared<PreparedStatementData>(StatementType::SELECT_STATEMENT);
  prepared->names = std::move(statement.names);
  prepared->types = std::move(statement.types);
  prepared->properties = binder.GetStatementProperties();
  prepared->physical_plan =
    PhysicalPlanGenerator{*this}.Plan(std::move(plan));
  RunToEnd(std::move(prepared));
  return GetExecutor().GetResult();
}

void ClientContext::RunToEnd(std::shared_ptr<PreparedStatementData> prepared) {
  QueryParameters parameters;
  parameters.result_eagerness = ResultEagerness::FORCED;
  prepared->Bind(*this, ArgumentsOf(parameters));
  auto collector =
    PhysicalResultCollector::GetResultCollector(*this, *prepared);
  StartExecutor(std::move(prepared), parameters, GetClientProperties(),
                std::move(collector));
  auto& executor = GetExecutor();
  for (auto state = executor.ExecuteTask(); !IsTerminal(state);
       state = executor.ExecuteTask()) {
    if (state == QueryResultState::BLOCKED ||
        state == QueryResultState::NO_TASKS_AVAILABLE) {
      executor.WaitForTask();
    }
  }
}

void ClientContext::RunTransaction(const TransactionInfo& info) {
  auto lock = LockContext();
  InitialCleanup(lock);
  ExecuteTransaction(info);
}

void ClientContext::CommitImplicitBlock() {
  auto lock = LockContext();
  InitialCleanup(lock);
  if (_session->InImplicitBlock()) {
    _session->Commit(*this);
  }
}

void ClientContext::FailBlock() {
  auto lock = LockContext();
  CleanupInternal(lock);
  if (_session->InImplicitBlock()) {
    _session->Rollback(*this);
  } else if (!_session->AutoCommit() && !_session->Aborted()) {
    _session->Abort(*this);
  }
}

void ClientContext::RunFunctionInTransaction(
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

std::unique_ptr<QueryResult> ClientContext::CompleteDelegated(
  ClientContextLock& lock, QueryResult& result) {
  for (auto state = ExecuteTaskInternal(lock, result); !IsObservable(state);
       state = ExecuteTaskInternal(lock, result)) {
    if (state == QueryResultState::BLOCKED ||
        state == QueryResultState::NO_TASKS_AVAILABLE) {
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

void ClientContext::WaitForTask(ClientContextLock& lock,
                                BaseQueryResult& result) {
  auto& executor = GetExecutor();
  if (!executor.HasTaskInProgress()) {
    executor.WaitForTask();
  }
}

QueryResultState ClientContext::ExecuteTaskInternal(
  ClientContextLock& lock, BaseQueryResult& result,
  std::function<void()> on_reschedule) {
  D_ASSERT(IsActiveResult(lock, result));
  auto& executor = GetExecutor();
  try {
    if (IsInterrupted() && !executor.HasError()) {
      throw InterruptException();
    }
    const auto state = executor.ExecuteTask(std::move(on_reschedule));
    UpdateProgress(state);
    return state;
  } catch (const std::exception& ex) {
    return FailQuery(result, ErrorData{ex});
  }
}

QueryResultState ClientContext::FailQuery(BaseQueryResult& result,
                                          ErrorData error) {
  if (error.Type() == ExceptionType::INTERRUPT && GetExecutor().HasError()) {
    error = GetExecutor().GetError();
  }
  ProcessError(error, _active_query->query);
  result.SetError(std::move(error));
  EndQuery(QueryEnd::Failed);
  return QueryResultState::EXECUTION_ERROR;
}

void ClientContext::UpdateProgress(QueryResultState state) {
  auto* bar = _active_query->progress_bar.get();
  if (!bar || !bar->PrintEnabled()) {
    return;
  }
  bar->Update(IsObservable(state));
  const auto progress = bar->GetDetailedQueryProgress();
  absl::MutexLock lock{_query_progress_lock};
  _query_progress = progress;
}

void ClientContext::StopReadingProgress() {
  absl::MutexLock lock{_query_progress_lock};
  _read_progress_bar = nullptr;
}

}  // namespace duckdb
