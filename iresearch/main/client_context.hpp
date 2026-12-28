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

#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/login.hpp"
#include "catalog/oid.hpp"
#include "catalog/role_graph.hpp"
#include "catalog/scope.hpp"
#include "catalog/secrets_of.hpp"
#include "iresearch/common/enums/query_result_state.hpp"
#include "iresearch/common/enums/role_capability.hpp"
#include "iresearch/common/enums/set_scope.hpp"
#include "iresearch/common/enums/statement_type.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/profiler.hpp"
#include "iresearch/common/progress_bar/progress_bar.hpp"
#include "iresearch/common/query_context.hpp"
#include "iresearch/common/random_engine.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/logging/logging.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/main/client_context_file_opener.hpp"
#include "iresearch/main/client_properties.hpp"
#include "iresearch/main/plan_record.hpp"
#include "iresearch/main/query_parameters.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/main/setting_info.hpp"
#include "iresearch/parser/parsed_data/transaction_info.hpp"
#include "iresearch/planner/expression/bound_parameter_data.hpp"
#include "iresearch/storage/buffer/session_memory.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/lazy.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_error.hpp"

namespace irs::httpfs {

class QueryState;

}  // namespace irs::httpfs
namespace sdb::catalog {

class CatalogView;
class Session;
class Transaction;
enum class Isolation : uint8_t;

}  // namespace sdb::catalog
namespace duckdb {

class Binder;
class BufferManager;
class BufferedData;
class CopyOutputGate;
class Executor;
class Logger;
class LogicalOperator;
class PreparedStatement;
class PreparedStatementData;
class PreparedStatementEntry;
class QueryProfiler;
class RejectedFiles;
class RowSource;
class SQLStatement;
class SchedulerAccount;
struct BoundStatement;
struct ActiveQueryContext;
struct ParserOptions;

enum class ClientInterruptState : uint8_t {
  NOT_INTERRUPTED,
  INTERRUPTED,
  INTERRUPTS_SUPPRESSED,
};

class [[nodiscard]] ClientContextLock final {
 public:
  explicit ClientContextLock(absl::Mutex& mutex) : _lock{mutex} {}

 private:
  absl::MutexLock _lock;
};

struct RowStream {
  std::string path;
  std::shared_ptr<RowSource> source;
};

class ClientContext : public std::enable_shared_from_this<ClientContext> {
  friend class BufferedData;
  friend class QueryResult;

 public:
  using ParameterTypes = optional_ptr<const identifier_map_t<LogicalType>>;

  virtual ~ClientContext();

  sdb::catalog::Session& Session() const noexcept { return *_session; }
  sdb::catalog::Transaction& Transaction() const;
  const sdb::catalog::CatalogView& View() const;
  const sdb::catalog::RoleAccess& Role(sdb::catalog::Oid bound = 0,
                                       sdb::catalog::Oid database = 0) const;

  static sdb::catalog::Isolation SupportedIsolation(
    TransactionIsolationLevel level);
  void SetIsolation(sdb::catalog::Isolation isolation);
  void SetReadOnly(bool on);
  void SetDeferrable(bool on);

  virtual void AddNotice(irs::pg::SqlErrorData notice) = 0;
  virtual void WarnUserNoThrow(irs::pg::SqlErrorData warning) noexcept = 0;
  virtual void OnSettingChange(std::string_view name, SetScope scope,
                               OwnSetting previous);
  virtual void OnQueryBegin() {}
  virtual void OnQueryEnd() {}
  virtual void OnBoundPlan(std::unique_ptr<LogicalOperator>& plan) {}
  virtual void OnShownPlan(Binder& binder, LogicalOperator& plan,
                           PreparedStatementData& prepared) {}
  virtual optional_ptr<CopyOutputGate> GetCopyOutputGate(
    std::string_view file_path) {
    return nullptr;
  }

  struct AccessScope {
    const sdb::catalog::RoleAccess* role = nullptr;
    sdb::catalog::SecretsOf secrets = sdb::catalog::SecretsOf::Session;
    bool catalog = false;
    bool during_execution = false;
    optional_ptr<StatementProperties> properties;
    mutable std::vector<std::string> storage_locations;
    mutable absl::Mutex recording;
  };

  class [[nodiscard]] AccessScopeGuard final {
   public:
    AccessScopeGuard(optional_ptr<ClientContext> context,
                     const AccessScope& scope)
      : _context{context && (scope.during_execution || !context->IsExecuting())
                   ? context
                   : nullptr},
        _previous{_context ? _context->access_scope : nullptr} {
      if (_context) {
        _context->access_scope = &scope;
      }
    }
    ~AccessScopeGuard() {
      if (_context) {
        _context->access_scope = _previous;
      }
    }
    AccessScopeGuard(const AccessScopeGuard&) = delete;
    AccessScopeGuard& operator=(const AccessScopeGuard&) = delete;

   private:
    optional_ptr<ClientContext> _context;
    optional_ptr<const AccessScope> _previous;
  };

  class [[nodiscard]] PlanningGuard final {
   public:
    PlanningGuard(ClientContext& context, const StatementProperties& planned)
      : _context{context},
        _previous{std::exchange(context.planned_properties, &planned)} {}
    ~PlanningGuard() { _context.planned_properties = _previous; }
    PlanningGuard(const PlanningGuard&) = delete;
    PlanningGuard& operator=(const PlanningGuard&) = delete;

   private:
    ClientContext& _context;
    optional_ptr<const StatementProperties> _previous;
  };

  bool IsExecuting() const noexcept;
  optional_ptr<const StatementProperties> ActiveStatementProperties() const;
  void CheckFileAccess(const std::string& path, RoleCapability sufficient);
  sdb::catalog::SecretsOf SecretsFor(std::string_view path) const;

  void WarnUser(std::string_view message, int errcode = ERRCODE_WARNING);
  void ProcessError(ErrorData& error, std::string_view query) const;
  [[noreturn]] static void ThrowAborted();
  [[noreturn]] static void ThrowSeveralStatements();
  [[noreturn]] static void ThrowPreparedExists(std::string_view name);
  [[noreturn]] static void ThrowPreparedMissing(std::string_view name);

  void InterruptFromSignal();
  void Interrupt();
  void Terminate();
  bool IsInterrupted() const;
  void ClearInterrupt();
  void SuppressInterrupts();
  void InterruptCheck() const;
  bool InterruptPending() const;
  void OutdatePlan() noexcept;

  template<typename F>
  void Await(const F& condition) {
    if (condition()) {
      return;
    }
    auto ready = [&] { return condition() || IsInterrupted(); };
    Block(absl::Condition{&ready});
  }
  static absl::Mutex& AwaitMutex();
  static void Notify();

  std::unique_ptr<QueryResult> Query(std::string_view query,
                                     QueryParameters parameters);
  std::unique_ptr<QueryResult> Query(std::unique_ptr<SQLStatement> statement,
                                     QueryParameters parameters);
  std::unique_ptr<QueryResult> Query(std::unique_ptr<SQLStatement> statement,
                                     std::shared_ptr<ResultFormat> format);
  std::unique_ptr<QueryResult> Submit(std::string_view query,
                                      const QueryParameters& parameters);
  std::unique_ptr<QueryResult> Submit(std::unique_ptr<SQLStatement> statement,
                                      const QueryParameters& parameters);
  std::unique_ptr<QueryResult> RunInternalStatement(
    std::unique_ptr<SQLStatement> statement, const QueryParameters& parameters);
  std::unique_ptr<QueryResult> SubmitInternalStatement(
    std::unique_ptr<SQLStatement> statement, const QueryParameters& parameters);
  void RunNested(std::unique_ptr<SQLStatement> statement);
  std::unique_ptr<QueryResult> RunBound(Binder& binder,
                                        BoundStatement statement);
  void RunTransaction(const TransactionInfo& info);
  void CommitImplicitBlock();
  void FailBlock();
  void RunFunctionInTransaction(absl::FunctionRef<void()> function);
  std::unique_ptr<LogicalOperator> ExtractPlan(std::string_view query);
  std::shared_ptr<const PreparedStatementData> BindStatement(
    std::unique_ptr<SQLStatement> statement);
  void Destroy();

  std::unique_ptr<PreparedStatement> Prepare(std::string_view query,
                                             ParameterTypes types = nullptr);
  std::unique_ptr<PreparedStatement> Prepare(
    std::unique_ptr<SQLStatement> statement, ParameterTypes types = nullptr,
    optional_ptr<const Identifier> name = nullptr);
  std::unique_ptr<PreparedStatement> Replan(
    const std::shared_ptr<PreparedStatementEntry>& entry,
    std::unique_ptr<SQLStatement> statement, ParameterTypes types = nullptr);
  std::unique_ptr<PreparedStatement> PrepareCustomPlan(
    const std::shared_ptr<PreparedStatementEntry>& entry,
    std::unique_ptr<SQLStatement> statement, ParameterTypes types = nullptr);
  std::unique_ptr<PreparedStatement> HandleOf(
    std::shared_ptr<PreparedStatementEntry> entry);
  std::shared_ptr<PreparedStatementEntry> RegisterPreparedStatement(
    const Identifier& name, std::unique_ptr<SQLStatement> statement);
  void RemovePreparedStatement(std::string_view name);
  static bool IsPreparedStatementHandle(std::string_view name);
  bool IsCurrent(std::string_view handle,
                 const std::shared_ptr<PreparedStatementData>& plan);

  SettingLookupResult TryGetCurrentSetting(const sdb::catalog::RunScope* scope,
                                           std::string_view name,
                                           Value& result);
  SettingLookupResult TryGetCurrentSetting(std::string_view name,
                                           Value& result) const;
  SettingLookupResult TryGetFileSetting(std::string_view name,
                                        Value& result) const;
  template<typename T>
  SettingLookupResult TryGetCurrentSetting(std::string_view name,
                                           T& result) const {
    Value value;
    const auto found = TryGetCurrentSetting(name, value);
    if (found) {
      result = value.GetValue<T>();
    }
    return found;
  }

  bool IsActiveResult(ClientContextLock& lock, BaseQueryResult& result);
  bool HasActiveQuery() const noexcept { return !!_active_query; }
  void ResumeQuery(bool failure_keeps_block);
  Executor& GetExecutor();
  std::string_view GetCurrentQuery() const;
  uint64_t CurrentQueryNumber() const;
  QueryProgress GetQueryProgress();
  const std::shared_ptr<SchedulerAccount>& GetSchedulerAccount() const {
    return _scheduler_account;
  }
  void SetSchedulerAccount(std::shared_ptr<SchedulerAccount> account);
  Logger& GetLogger() const { return *logger; }
  connection_t GetConnectionId() const;
  ClientProperties GetClientProperties();
  ParserOptions GetParserOptions();

  const std::shared_ptr<SessionMemory> memory;
  std::atomic<ClientInterruptState> interrupt_state{
    ClientInterruptState::NOT_INTERRUPTED};
  optional_idx query_deadline;
  optional_idx caller_deadline;
  Profiler parser_timer;
  irs::Lazy<std::shared_ptr<irs::httpfs::QueryState>> http_state;
  irs::Lazy<std::shared_ptr<RejectedFiles>> rejected_files;
  RowStream row_stream;
  std::shared_ptr<Logger> logger;
  ClientConfig config;
  std::shared_ptr<QueryProfiler> profiler;
  RandomEngine random_engine;
  ClientFileSystem file_system{*this};
  std::unique_ptr<BufferManager> buffer_manager;
  irs::containers::FlatHashMap<std::string,
                               std::shared_ptr<PreparedStatementEntry>>
    prepared_statements;
  PlanRecord uses;
  optional_ptr<const AccessScope> access_scope;
  optional_ptr<const StatementProperties> planned_properties;

 protected:
  explicit ClientContext(sdb::catalog::Login login);

 private:
  class NestedQuery;

  enum class QueryEnd : uint8_t {
    Finished,
    Abandoned,
    Failed,
  };

  ClientContextLock LockContext() { return ClientContextLock{_context_lock}; }
  void Block(const absl::Condition& ready);
  bool HidesSecrets() const;

  const SQLStatement& ExecutedBy(const SQLStatement& statement) const;
  void EnsureTransaction();
  void BeginBlock(const TransactionInfo& info);
  void EndBlock(const TransactionInfo& info);
  void ExecuteTransaction(const TransactionInfo& info);
  void EndTransaction(QueryEnd end);

  void StartQuery(std::string_view query, bool failure_keeps_block = false);
  void StartDeadline();
  ErrorData EndQuery(QueryEnd end);
  void FinishQuery(ErrorData& error);
  void CleanupInternal(ClientContextLock& lock,
                       BaseQueryResult* result = nullptr);
  void InitialCleanup(ClientContextLock& lock);

  std::unique_ptr<SQLStatement> ParseStatement(std::string_view query);
  std::unique_ptr<SQLStatement> VerifyPrepared(ClientContextLock& lock,
                                               SQLStatement& statement);
  std::unique_ptr<SQLStatement> VerifyExplained(ClientContextLock& lock,
                                                SQLStatement& statement,
                                                bool as_sql, bool strict);
  void StatementVerification(ClientContextLock& lock,
                             std::unique_ptr<SQLStatement>& statement,
                             const QueryParameters& parameters);

  std::shared_ptr<PreparedStatementData> Plan(
    std::unique_ptr<SQLStatement> statement, const QueryParameters& parameters);
  std::shared_ptr<PreparedStatementData> CreatePreparedStatement(
    std::unique_ptr<SQLStatement> statement, const QueryParameters& parameters);
  void CheckWrites(const StatementProperties& properties,
                   std::string_view command);
  std::shared_ptr<BufferedData> StartExecutor(
    std::shared_ptr<PreparedStatementData> prepared,
    const QueryParameters& parameters,
    std::unique_ptr<PhysicalOperator> collector);
  void RunToEnd(std::shared_ptr<PreparedStatementData> prepared);

  std::unique_ptr<QueryResult> SubmitTransaction(const SQLStatement& statement,
                                                 const TransactionInfo& info);
  std::unique_ptr<QueryResult> SubmitPlan(
    ClientContextLock& lock, std::shared_ptr<PreparedStatementData> prepared,
    const QueryParameters& parameters);
  std::unique_ptr<QueryResult> SubmitStatement(
    ClientContextLock& lock, std::unique_ptr<SQLStatement> statement,
    const QueryParameters& parameters);
  std::unique_ptr<QueryResult> SubmitInternal(
    ClientContextLock& lock, std::unique_ptr<SQLStatement> statement,
    const QueryParameters& parameters, bool verify);
  std::unique_ptr<QueryResult> RunStatement(
    ClientContextLock& lock, std::unique_ptr<SQLStatement> statement,
    const QueryParameters& parameters, bool verify);

  std::string NewHandle();
  std::shared_ptr<PreparedStatementEntry> AddUnplanned(
    const Identifier& name, std::unique_ptr<SQLStatement> statement);
  std::unique_ptr<PreparedStatement> PrepareInternal(
    ClientContextLock& lock, std::unique_ptr<SQLStatement> statement,
    ParameterTypes types, optional_ptr<const Identifier> name,
    bool failure_keeps_block = false);

  std::unique_ptr<QueryResult> CompleteDelegated(ClientContextLock& lock,
                                                 QueryResult& result);
  void WaitForTask(ClientContextLock& lock, BaseQueryResult& result);
  QueryResultState ExecuteTaskInternal(
    ClientContextLock& lock, BaseQueryResult& result,
    std::function<void()> on_reschedule = {});
  QueryResultState FailQuery(BaseQueryResult& result, ErrorData error);
  void UpdateProgress(QueryResultState state);
  void StopReadingProgress();

  ErrorData Failed(const std::exception& ex, std::string_view query);
  std::unique_ptr<QueryResult> EmptyResult(StatementType type);

  absl::Mutex _context_lock;
  std::unique_ptr<ActiveQueryContext> _active_query;
  absl::Mutex _query_progress_lock;
  QueryProgress _query_progress;
  optional_ptr<ProgressBar> _read_progress_bar;
  std::shared_ptr<SchedulerAccount> _scheduler_account;
  std::shared_ptr<Logger> _session_logger;
  std::unique_ptr<sdb::catalog::Session> _session;
  uint64_t _handles = 0;
  std::atomic<bool> _terminated{false};
};

}  // namespace duckdb
