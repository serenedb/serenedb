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

#pragma once

#include <absl/cleanup/cleanup.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/set_scope.hpp"
#include "iresearch/runtime/setting_info.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/memory/pointer_union.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/lazy.hpp"
#include "iresearch/utils/system/profiler.hpp"
#include "server/catalog/login.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/catalog/scope.hpp"
#include "server/catalog/secret/secrets_of.hpp"
#include "server/catalog/session.hpp"
#include "server/parser/info/transaction.hpp"
#include "server/parser/statement_type.hpp"
#include "server/planner/bound_parameter_data.hpp"
#include "server/replication/origin_session.hpp"
#include "server/session/client_properties.hpp"
#include "server/session/connection_lock.hpp"
#include "server/session/file_opener.hpp"
#include "server/session/open_cursor.hpp"
#include "server/session/progress/bar.hpp"
#include "server/session/progress/registry.hpp"
#include "server/session/query_parameters.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_state.hpp"
#include "server/session/settings/config.hpp"
#include "server/storage/backup/session.hpp"

namespace duckdb {

class Binder;
class BufferedData;
class CopyOutputGate;
class Executor;
class LogicalOperator;
class PhysicalOperator;
class PreparedStatement;
class PreparedStatementData;
class PreparedStatementEntry;
class QueryProfiler;
class RejectedFiles;
class RowSource;
class SQLStatement;
struct ActiveQueryContext;
struct BoundStatement;
struct ParserOptions;
struct PlannedAhead;

}  // namespace duckdb
namespace irs::httpfs {

class QueryState;

}  // namespace irs::httpfs
namespace sdb::catalog {

class CatalogView;
class PlanUses;
class Transaction;
enum class Isolation : uint8_t;

}  // namespace sdb::catalog
namespace sdb::otel {

struct LogRecord;
struct Span;
struct Metric;
template<typename Record>
struct ExportRequest;

}  // namespace sdb::otel
namespace sdb::connector {

struct EsBulkInput;
class CopyOutput;

}  // namespace sdb::connector
namespace sdb::connector::ai {

class AIQuery;

}  // namespace sdb::connector::ai
namespace sdb::replication {

struct ReplBatch;

}  // namespace sdb::replication
namespace sdb::network::pg {

class WireSinkContext;

}  // namespace sdb::network::pg
namespace irs::pg {

class CopyInBatches;

}  // namespace irs::pg
namespace sdb::network {

class CancelRegistry;
class SendGate;

}  // namespace sdb::network
namespace sdb::pg {

struct LoginCheck {
  catalog::Login login;
  bool superuser = false;
  int32_t role_conn_limit = -1;
  int32_t database_conn_limit = -1;
  irs::pg::SqlErrorData error;
};

LoginCheck RequireLoginRole(std::string_view user, std::string_view dbname);

void CheckConnectionLimits(const LoginCheck& login, std::string_view user,
                           std::string_view dbname);

bool TerminateBackend(duckdb::ClientContext& context, int32_t pid);

}  // namespace sdb::pg
namespace sdb {

using SideChannel =
  PointerUnion<irs::pg::CopyInBatches, otel::ExportRequest<otel::LogRecord>,
               otel::ExportRequest<otel::Span>,
               otel::ExportRequest<otel::Metric>, connector::EsBulkInput,
               replication::ReplBatch, connector::CopyOutput>;

catalog::Login LoginAs(catalog::Oid role, catalog::Oid database);
catalog::Login EmbeddedLogin();

struct SessionIdentity {
  catalog::Login login;
  std::string_view system_user;
  std::string_view claims;
  message::Buffer* send_buffer = nullptr;
  network::SendGate* send_gate = nullptr;
  network::CancelRegistry* cancel_registry = nullptr;
  std::shared_ptr<const pg::ClientNetwork> network;
  std::string work;
};

struct RowStream {
  std::string path;
  std::shared_ptr<duckdb::RowSource> source;
};

class ConnectionContext final
  : public duckdb::ClientContext,
    public std::enable_shared_from_this<ConnectionContext> {
  friend class duckdb::BufferedData;
  friend class duckdb::QueryResult;

 public:
  using ParameterTypes =
    duckdb::optional_ptr<const duckdb::identifier_map_t<duckdb::LogicalType>>;

  explicit ConnectionContext(const SessionIdentity& identity);
  ~ConnectionContext() final;

  static ConnectionContext& Get(duckdb::ClientContext& context) noexcept {
    return irs::utils::downCast<ConnectionContext>(context);
  }
  static const ConnectionContext& Get(
    const duckdb::ClientContext& context) noexcept {
    return irs::utils::downCast<ConnectionContext>(context);
  }

  catalog::Session& Session() const noexcept { return *_session; }
  catalog::Transaction& Transaction() const;
  const catalog::CatalogView& View() const { return Transaction().View(); }
  // Of an attached directory, or the one whose rows are replayed; none if this
  // server's own catalog holds the object
  catalog::VersionPtr OtherCatalogHolding(catalog::Oid oid) const;
  const catalog::RoleAccess& Role(catalog::Oid bound = 0,
                                  catalog::Oid database = 0) const;

  static catalog::Isolation SupportedIsolation(
    duckdb::TransactionIsolationLevel level);
  void SetIsolation(catalog::Isolation isolation);
  void SetReadOnly(bool on);
  void SetDeferrable(bool on);

  struct AccessScope {
    const catalog::RoleAccess* role = nullptr;
    catalog::SecretsOf secrets = catalog::SecretsOf::Session;
    bool catalog = false;
    bool during_execution = false;
    mutable std::atomic<bool> uses_files = false;
    mutable std::atomic<bool> looks_at_files = false;
    duckdb::optional_ptr<duckdb::StatementProperties> properties;
    mutable std::vector<std::string> storage_locations;
    mutable absl::Mutex recording;
  };

  class [[nodiscard]] AccessScopeGuard final {
   public:
    AccessScopeGuard(duckdb::ClientContext& client, const AccessScope& scope) {
      auto& context = Get(client);
      if (!scope.during_execution && context.IsExecuting()) {
        return;
      }
      _context = context;
      _previous = _context->access_scope;
      _context->access_scope = &scope;
    }
    ~AccessScopeGuard() {
      if (_context) {
        _context->access_scope = _previous;
      }
    }
    AccessScopeGuard(const AccessScopeGuard&) = delete;
    AccessScopeGuard& operator=(const AccessScopeGuard&) = delete;

   private:
    duckdb::optional_ptr<ConnectionContext> _context;
    duckdb::optional_ptr<const AccessScope> _previous;
  };

  class [[nodiscard]] PlanningGuard final {
   public:
    PlanningGuard(ConnectionContext& context,
                  const duckdb::StatementProperties& planned)
      : _context{context},
        _previous{std::exchange(context.planned_properties, &planned)} {}
    ~PlanningGuard() { _context.planned_properties = _previous; }
    PlanningGuard(const PlanningGuard&) = delete;
    PlanningGuard& operator=(const PlanningGuard&) = delete;

   private:
    ConnectionContext& _context;
    duckdb::optional_ptr<const duckdb::StatementProperties> _previous;
  };

  bool IsExecuting() const noexcept;
  duckdb::optional_ptr<const duckdb::StatementProperties>
  ActiveStatementProperties() const;
  duckdb::StatementType ActiveStatementType() const;
  void CheckFileAccess(const std::string& path,
                       duckdb::RoleCapability sufficient);
  catalog::SecretsOf SecretsFor(std::string_view path) const;
  bool MayUse(const catalog::Object& secret) const;
  bool OpensAnyFile() const;

  void NameTimeout(irs::pg::SqlErrorData& error) const;
  void ProcessError(irs::pg::SqlErrorData& error, std::string_view query) const;
  [[noreturn]] static void ThrowAborted();
  [[noreturn]] static void ThrowSeveralStatements();
  [[noreturn]] static void ThrowPreparedExists(std::string_view name);
  [[noreturn]] static void ThrowPreparedMissing(std::string_view name);

  std::unique_ptr<duckdb::QueryResult> Query(
    std::string_view query, duckdb::QueryParameters parameters);
  std::unique_ptr<duckdb::QueryResult> Query(
    std::unique_ptr<duckdb::SQLStatement> statement,
    duckdb::QueryParameters parameters);
  std::unique_ptr<duckdb::QueryResult> Query(
    std::unique_ptr<duckdb::SQLStatement> statement,
    std::shared_ptr<duckdb::ResultFormat> format);
  std::unique_ptr<duckdb::QueryResult> Submit(
    std::string_view query, const duckdb::QueryParameters& parameters);
  std::unique_ptr<duckdb::QueryResult> Submit(
    std::unique_ptr<duckdb::SQLStatement> statement,
    const duckdb::QueryParameters& parameters);
  std::unique_ptr<duckdb::QueryResult> RunInternalStatement(
    std::unique_ptr<duckdb::SQLStatement> statement,
    const duckdb::QueryParameters& parameters);
  std::unique_ptr<duckdb::QueryResult> SubmitInternalStatement(
    std::unique_ptr<duckdb::SQLStatement> statement,
    const duckdb::QueryParameters& parameters);
  void RunNested(std::unique_ptr<duckdb::SQLStatement> statement);
  std::unique_ptr<duckdb::QueryResult> RunBound(
    duckdb::Binder& binder, duckdb::BoundStatement statement);
  void RunTransaction(const duckdb::TransactionInfo& info);
  void CommitImplicitBlock();
  void FailBlock();
  void RunFunctionInTransaction(absl::FunctionRef<void()> function);
  std::unique_ptr<duckdb::LogicalOperator> ExtractPlan(std::string_view query);
  std::shared_ptr<const duckdb::PreparedStatementData> DescribeExecution(
    std::unique_ptr<duckdb::SQLStatement> execute,
    std::shared_ptr<const duckdb::PreparedStatementData> statement);
  void Destroy();

  std::unique_ptr<duckdb::PreparedStatement> Prepare(
    std::string_view query, ParameterTypes types = nullptr);
  std::unique_ptr<duckdb::PreparedStatement> Prepare(
    std::unique_ptr<duckdb::SQLStatement> statement,
    ParameterTypes types = nullptr,
    duckdb::optional_ptr<const duckdb::Identifier> name = nullptr);
  std::unique_ptr<duckdb::PreparedStatement> Replan(
    const std::shared_ptr<duckdb::PreparedStatementEntry>& entry,
    std::unique_ptr<duckdb::SQLStatement> statement,
    ParameterTypes types = nullptr);
  std::unique_ptr<duckdb::PreparedStatement> PrepareCustomPlan(
    const std::shared_ptr<duckdb::PreparedStatementEntry>& entry,
    std::unique_ptr<duckdb::SQLStatement> statement,
    ParameterTypes types = nullptr);
  std::unique_ptr<duckdb::PreparedStatement> HandleOf(
    std::shared_ptr<duckdb::PreparedStatementEntry> entry);
  std::shared_ptr<duckdb::PreparedStatementEntry> RegisterPreparedStatement(
    const duckdb::Identifier& name,
    std::unique_ptr<duckdb::SQLStatement> statement);
  void RemovePreparedStatement(std::string_view name);
  static bool IsPreparedStatementHandle(std::string_view name);
  bool IsCurrent(std::string_view handle,
                 const std::shared_ptr<duckdb::PreparedStatementData>& plan);

  catalog::PlanUses* Uses() const noexcept {
    return OnPlannerThread() ? _uses.get() : nullptr;
  }
  std::shared_ptr<catalog::PlanUses> SwapUses(
    std::shared_ptr<catalog::PlanUses> uses) noexcept;
  void OutdatePlan() noexcept;

  std::unique_ptr<duckdb::PlannedAhead> TakePlannedAhead(
    std::string_view query);
  void ForgetPlannedAhead() noexcept;

  duckdb::SettingLookupResult TryGetCurrentSetting(
    const catalog::RunScope* scope, std::string_view name,
    duckdb::Value& result);
  duckdb::SettingLookupResult TryGetCurrentSetting(std::string_view name,
                                                   duckdb::Value& result) const;
  duckdb::SettingLookupResult TryGetFileSetting(std::string_view name,
                                                duckdb::Value& result) const;
  template<typename T>
  duckdb::SettingLookupResult TryGetCurrentSetting(std::string_view name,
                                                   T& result) const {
    duckdb::Value value;
    const auto found = TryGetCurrentSetting(name, value);
    if (found) {
      result = value.GetValue<T>();
    }
    return found;
  }

  bool IsActiveResult(ConnectionLock& lock, duckdb::BaseQueryResult& result);
  std::shared_ptr<const duckdb::PreparedStatementData> StatementOf(
    const duckdb::BaseQueryResult& result) const;
  bool HasActiveQuery() const noexcept { return !!_active_query; }
  void ResumeQuery(bool failure_keeps_block);
  duckdb::Executor& GetExecutor();
  std::string_view GetCurrentQuery() const;
  uint64_t CurrentQueryNumber() const;
  duckdb::QueryProgress GetQueryProgress();
  duckdb::ClientProperties GetClientProperties();
  duckdb::ParserOptions GetParserOptions();

  std::string_view User() const noexcept { return _user; }
  std::string_view SystemUser() const noexcept { return _system_user; }
  std::string_view LoginClaims() const noexcept { return _login_claims; }
  int32_t GetBackendPid() const noexcept {
    return Session().LoggedIn().process;
  }
  auto* GetCancelRegistry() const noexcept { return _cancel_registry; }

  void ChooseRole(catalog::Oid role);
  void SetSessionRole(catalog::Oid role);
  void ApplyLoginSettings();
  void StartWith(std::string_view setting, std::string_view value,
                 const catalog::RoleAccess& role);
  void WorkForServer();
  void LeaveRegistry();

  auto* GetSendBuffer() const noexcept { return _send_buffer; }
  auto* GetSendGate() const noexcept { return _send_gate; }

  template<typename T>
  void SetSideChannel(T* value) {
    _side_channel.Set(value);
  }

  template<typename T>
  T* GetSideChannel() const {
    return _side_channel.Get<T>();
  }

  void PreventInTransactionBlock(std::string_view statement) const;

  bool HasNotices() const { return _notices.load(std::memory_order_relaxed); }

  template<typename Fn>
  void ConsumeNotices(Fn&& fn) {
    auto* node = _notices.exchange(nullptr, std::memory_order_acquire);
    NoticeNode* fifo = nullptr;
    while (node) {
      auto* next = std::exchange(node->next, fifo);
      fifo = std::exchange(node, next);
    }
    absl::Cleanup free_rest = [&fifo] {
      while (fifo) {
        delete std::exchange(fifo, fifo->next);
      }
    };
    while (fifo) {
      std::unique_ptr<NoticeNode> current{std::exchange(fifo, fifo->next)};
      fn(current->data);
    }
  }

  std::optional<std::string> Get(std::string_view key);

  void SetSetting(std::string_view key, const duckdb::Value& value);

  void OnTransactionEnd(bool committed) noexcept;

  [[nodiscard]] auto InternalStatements() noexcept {
    ++_internal_statements;
    return absl::Cleanup{[this] { --_internal_statements; }};
  }

  struct ShownCommand {
    pg::ProgressCommand command = pg::ProgressCommand::None;
    pg::ProgressIoType io = pg::ProgressIoType::None;
    catalog::Oid relid = 0;
  };
  [[nodiscard]] auto ShowNextQueryAs(const ShownCommand& shown) noexcept {
    if (shown.command != pg::ProgressCommand::None) {
      _next_shown = shown;
    }
    return absl::Cleanup{[this] { _next_shown = {}; }};
  }
  pg::ProgressMetrics& Progress() const noexcept { return _progress->metrics; }
  const std::shared_ptr<pg::ProgressSource>& ProgressSource() const noexcept {
    return _progress;
  }
  void ReportIdle();
  void ReportQuery(std::string_view query);

  std::atomic<int> copy_stdin_open_count = 0;

  std::shared_ptr<network::pg::WireSinkContext> wire_sink;

  irs::Lazy<std::shared_ptr<connector::ai::AIQuery>> ai_query;

  bool plans_ahead = false;
  // The catalog whose rows are replayed from its log
  catalog::VersionPtr replayed;
  uint32_t job_depth = 0;

  std::unique_ptr<replication::OriginSession> replication_origin;

  backup::BackupSession::Lease backup_lease;

  void AddNotice(irs::pg::SqlErrorData notice) final;
  void WarnUserNoThrow(irs::pg::SqlErrorData warning) noexcept final;
  std::shared_ptr<const duckdb::TimestampTzZone> TimeZone() final;
  void OnSettingChange(std::string_view name, duckdb::SetScope scope,
                       duckdb::OwnSetting previous);
  duckdb::optional_ptr<duckdb::CopyOutputGate> GetCopyOutputGate(
    std::string_view file_path);

  duckdb::optional_idx caller_deadline;
  duckdb::Profiler parser_timer;
  irs::Lazy<std::shared_ptr<irs::httpfs::QueryState>> http_state;
  irs::Lazy<std::shared_ptr<duckdb::RejectedFiles>> rejected_files;
  RowStream row_stream;
  std::shared_ptr<duckdb::QueryProfiler> profiler;
  duckdb::RandomEngine random_engine;
  duckdb::progress_bar_display_create_func_t display_create_func;
  std::function<void(duckdb::idx_t rows, duckdb::idx_t bytes)>
    sink_progress_callback;
  std::unique_ptr<duckdb::PhysicalOperator> (*get_result_collector)(
    duckdb::ClientContext& context,
    duckdb::PreparedStatementData& data) = nullptr;
  irs::containers::FlatHashMap<std::string,
                               std::shared_ptr<duckdb::PreparedStatementEntry>>
    prepared_statements;
  irs::containers::FlatHashMap<std::string, OpenCursor> cursors;
  duckdb::optional_ptr<const AccessScope> access_scope;
  duckdb::optional_ptr<const duckdb::StatementProperties> planned_properties;

 private:
  class NestedQuery;

  enum class QueryEnd : uint8_t {
    Finished,
    Abandoned,
    Failed,
  };

  struct NoticeNode {
    irs::pg::SqlErrorData data;
    NoticeNode* next;
  };

  struct SavedSetting {
    duckdb::OwnSetting own;
    catalog::Oid session_role = 0;
    catalog::Oid chosen_role = 0;
  };

  struct ChangedSetting {
    SavedSetting before;
    std::optional<SavedSetting> after_commit;
  };

  bool Listed() const noexcept {
    return _progress->client_backend || !_work.empty();
  }

  ConnectionLock LockContext() { return ConnectionLock{_context_lock}; }
  bool HidesSecrets() const;
  bool EachFileRole(
    absl::FunctionRef<bool(const catalog::RoleAccess&)> matches) const;

  const duckdb::SQLStatement& ExecutedBy(
    const duckdb::SQLStatement& statement) const;
  void EnsureTransaction();
  void BeginBlock(const duckdb::TransactionInfo& info);
  void EndBlock(const duckdb::TransactionInfo& info);
  void ExecuteTransaction(const duckdb::TransactionInfo& info);
  void EndTransaction(QueryEnd end);

  void StartQuery(std::string_view query, bool failure_keeps_block = false);
  void StartDeadline();
  irs::pg::SqlErrorData EndQuery(QueryEnd end);
  void FinishQuery(irs::pg::SqlErrorData& error);
  void CleanupInternal(ConnectionLock& lock,
                       duckdb::BaseQueryResult* result = nullptr);
  void InitialCleanup(ConnectionLock& lock);
  void OnQueryBegin();
  void OnQueryEnd();
  void OnShownPlan(duckdb::Binder& binder, duckdb::LogicalOperator& plan,
                   duckdb::PreparedStatementData& prepared);
  void StartReads(std::string_view query);
  void ForgetRemoteFiles() noexcept;
  void PlanAhead(duckdb::PlannedAhead planned);

  std::unique_ptr<duckdb::SQLStatement> ParseStatement(std::string_view query);
  std::unique_ptr<duckdb::SQLStatement> VerifyPrepared(
    ConnectionLock& lock, duckdb::SQLStatement& statement);
  std::unique_ptr<duckdb::SQLStatement> VerifyExplained(
    ConnectionLock& lock, duckdb::SQLStatement& statement, bool as_sql,
    bool strict);
  void StatementVerification(ConnectionLock& lock,
                             std::unique_ptr<duckdb::SQLStatement>& statement,
                             const duckdb::QueryParameters& parameters);

  std::shared_ptr<duckdb::PreparedStatementData> Plan(
    std::unique_ptr<duckdb::SQLStatement> statement,
    const duckdb::QueryParameters& parameters);
  std::shared_ptr<duckdb::PreparedStatementData> CreatePreparedStatement(
    std::unique_ptr<duckdb::SQLStatement> statement,
    const duckdb::QueryParameters& parameters);
  void CheckWrites(const duckdb::StatementProperties& properties,
                   std::string_view command);
  std::shared_ptr<duckdb::BufferedData> StartExecutor(
    std::shared_ptr<duckdb::PreparedStatementData> prepared,
    const duckdb::QueryParameters& parameters,
    std::unique_ptr<duckdb::PhysicalOperator> collector);
  void RunToEnd(std::shared_ptr<duckdb::PreparedStatementData> prepared);

  std::unique_ptr<duckdb::QueryResult> SubmitTransaction(
    const duckdb::SQLStatement& statement, const duckdb::TransactionInfo& info);
  std::unique_ptr<duckdb::QueryResult> SubmitPlan(
    ConnectionLock& lock,
    std::shared_ptr<duckdb::PreparedStatementData> prepared,
    const duckdb::QueryParameters& parameters);
  std::unique_ptr<duckdb::QueryResult> SubmitStatement(
    ConnectionLock& lock, std::unique_ptr<duckdb::SQLStatement> statement,
    const duckdb::QueryParameters& parameters);
  std::unique_ptr<duckdb::QueryResult> SubmitInternal(
    ConnectionLock& lock, std::unique_ptr<duckdb::SQLStatement> statement,
    const duckdb::QueryParameters& parameters, bool verify);
  std::unique_ptr<duckdb::QueryResult> RunStatement(
    ConnectionLock& lock, std::unique_ptr<duckdb::SQLStatement> statement,
    const duckdb::QueryParameters& parameters, bool verify);

  std::string NewHandle();
  std::shared_ptr<duckdb::PreparedStatementEntry> AddUnplanned(
    const duckdb::Identifier& name,
    std::unique_ptr<duckdb::SQLStatement> statement);
  std::unique_ptr<duckdb::PreparedStatement> PrepareInternal(
    ConnectionLock& lock, std::unique_ptr<duckdb::SQLStatement> statement,
    ParameterTypes types, duckdb::optional_ptr<const duckdb::Identifier> name,
    bool failure_keeps_block = false);

  std::unique_ptr<duckdb::QueryResult> CompleteDelegated(
    ConnectionLock& lock, duckdb::QueryResult& result);
  void WaitForTask(ConnectionLock& lock, duckdb::BaseQueryResult& result);
  duckdb::QueryResultState ExecuteTaskInternal(
    ConnectionLock& lock, duckdb::BaseQueryResult& result,
    std::function<void()> on_reschedule = {});
  duckdb::QueryResultState FailQuery(duckdb::BaseQueryResult& result,
                                     irs::pg::SqlErrorData error);
  void UpdateProgress(duckdb::QueryResultState state);
  void StopReadingProgress();

  irs::pg::SqlErrorData Failed(const std::exception& ex,
                               std::string_view query);
  std::unique_ptr<duckdb::QueryResult> EmptyResult(duckdb::StatementType type);

  void PublishSuperuser();
  void PublishApplicationName();
  void ResetAIQuery() noexcept;

  std::string LogText(const irs::pg::SqlErrorData& notice) const;
  void QueueForClient(irs::pg::SqlErrorData notice);

  void Save(std::string_view name, bool is_local, duckdb::OwnSetting previous);
  void Restore(std::string_view name, const SavedSetting& saved) noexcept;

  ConnectionFileSystem _files{*this};
  absl::Mutex _context_lock;
  std::unique_ptr<duckdb::ActiveQueryContext> _active_query;
  std::unique_ptr<duckdb::PlannedAhead> _planned_ahead;
  std::shared_ptr<catalog::PlanUses> _uses;
  absl::Mutex _query_progress_lock;
  duckdb::QueryProgress _query_progress;
  duckdb::optional_ptr<duckdb::ProgressBar> _read_progress_bar;
  std::unique_ptr<catalog::Session> _session;
  std::shared_ptr<duckdb::Logger> _session_logger;
  uint64_t _handles = 0;
  const std::string _user;
  const std::string _system_user;
  const std::string _login_claims;
  const std::string _work;
  network::CancelRegistry* const _cancel_registry;
  message::Buffer* const _send_buffer;
  network::SendGate* const _send_gate;
  SideChannel _side_channel;
  std::atomic<NoticeNode*> _notices{nullptr};
  std::shared_ptr<pg::ProgressSource> _progress;
  irs::containers::NodeHashMap<std::string, ChangedSetting,
                               duckdb::CaseInsensitiveStringHashFunction,
                               duckdb::CaseInsensitiveStringEquality>
    _changed_settings;
  uint64_t _published_settings = 0;
  ShownCommand _next_shown;
  uint32_t _internal_statements = 0;
  bool _query_in_transaction = false;
};

}  // namespace sdb
