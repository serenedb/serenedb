//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/client_context.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_set.hpp"
#include "iresearch/catalog/entry_lookup_info.hpp"
#include "iresearch/catalog/role_graph.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/deque.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/enums/query_result_state.hpp"
#include "iresearch/common/enums/prepared_statement_mode.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/pair.hpp"
#include "iresearch/common/unordered_set.hpp"
#include "iresearch/common/winapi.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/main/client_context_state.hpp"
#include "iresearch/main/client_properties.hpp"
#include "iresearch/main/external_dependencies.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/main/table_description.hpp"
#include "iresearch/planner/expression/bound_parameter_data.hpp"
#include "iresearch/transaction/transaction_context.hpp"
#include "iresearch/common/query_context.hpp"
#include "iresearch/logging/logging.hpp"
#include "iresearch/main/query_parameters.hpp"

namespace duckdb {
class Logger;

class Appender;
class AttachedDatabase;
class Binder;
class Catalog;
class CatalogSearchPath;
class ColumnDataCollection;
class CopyOutputGate;
class DatabaseInstance;
class FileOpener;
class LogicalOperator;
class PreparedStatement;
class PreparedStatementData;
class PreparedStatementEntry;
class StatementIterator;
class Relation;
class BufferedFileWriter;
class QueryProfiler;
class ClientContextLock;
class SchedulerAccount;
struct CreateScalarFunctionInfo;
class ScalarFunctionCatalogEntry;
struct ActiveQueryContext;
struct ParserOptions;
class SimpleBufferedData;
class BufferedData;
struct ClientData;
class ClientContextState;
class Connection;
class PhysicalTransaction;
class RegisteredStateManager;
struct TransactionInfo;

//! A statement parameter: identifier ($1 -> "1"), binding index, and inferred type (UNKNOWN if not inferred).
struct StatementParameter {
	Identifier identifier;
	idx_t index;
	LogicalType type;
};

//! A bound statement's signature: result schema (names/types) and parameter schema, without a
//! PreparedStatement. names/types are never empty; parameters are unordered (sort by index for positional use).
struct StatementSignature {
	vector<Identifier> names;
	vector<LogicalType> types;
	vector<StatementParameter> parameters;
	StatementProperties properties;
};

//! Interrupt state for the client context
enum class ClientInterruptState : uint8_t { NOT_INTERRUPTED, INTERRUPTED, INTERRUPTS_SUPPRESSED };

//! The ClientContext holds information relevant to the current client session
//! during execution
class ClientContext : public enable_shared_from_this<ClientContext> {
	friend class QueryResult;         // LockContext
	friend class BufferedData;        // ExecuteTaskInternal, PollInternal
	friend class SimpleBufferedData;  // ExecuteTaskInternal, PollInternal
	friend class BatchedBufferedData; // ExecuteTaskInternal, PollInternal
	friend class ConnectionManager;
	friend class Connection;
	friend class PhysicalTransaction;

public:
	DUCKDB_API explicit ClientContext(shared_ptr<DatabaseInstance> db,
	                                  shared_ptr<AttachedDatabase> shared_temporary_objects = nullptr);
	DUCKDB_API virtual ~ClientContext();

	//! The database that this client is connected to
	shared_ptr<DatabaseInstance> db;
	//! Interrupt state for the current query
	atomic<ClientInterruptState> interrupt_state {ClientInterruptState::NOT_INTERRUPTED};
	//! The deadline for the current query (TimePoint ticks)
	optional_idx query_deadline;
	//! Set of optional states (e.g. Caches) that can be held by the ClientContext
	unique_ptr<RegisteredStateManager> registered_state;
	//! The logger to be used by this ClientContext
	shared_ptr<Logger> logger;
	CachedLogConfig log_config;
	//! The client configuration
	ClientConfig config;
	//! The set of client-specific data
	unique_ptr<ClientData> client_data;
	//! Data for the currently running transaction
	TransactionContext transaction;

	//! PG session_user — the role the connection authenticated as. Used to
	//! resolve the literal "$user" placeholder in catalog_search_path. Set by
	//! the wire layer at connect time; updated on SET ROLE if applicable.
	string session_user;

public:
	virtual void ValidateIsolationLevel(TransactionIsolationLevel level) {
	}
	virtual bool EmitWarning(const char *message, std::string_view subtype) {
		return false;
	}
	virtual void OnSettingChange(const string &name, SetScope scope, const Value &previous) {
	}
	virtual void OnQueryBegin() {
	}
	virtual void OnQueryEnd() {
	}
	virtual void OnTransactionPreCommit(MetaTransaction &transaction) {
	}
	virtual void OnTransactionPreRollback(MetaTransaction &transaction) {
	}
	virtual void OnTransactionCommit(MetaTransaction &transaction) {
	}
	virtual void OnTransactionRollback(MetaTransaction &transaction) {
	}
	virtual void OnBoundPlan(Binder &binder, LogicalOperator &plan) {
	}
	virtual void OnStatementEnd() {
	}
	virtual optional_ptr<CopyOutputGate> GetCopyOutputGate(const string &file_path) {
		return nullptr;
	}
	idx_t BindingGeneration() const {
		return binding_generation.load(std::memory_order_relaxed);
	}
	void BumpBindingGeneration() {
		binding_generation.fetch_add(1, std::memory_order_relaxed);
	}

	struct AccessScope {
		optional_ptr<const RoleAccess> role;
		bool catalog = false;
		bool during_execution = false;
		optional_ptr<StatementProperties> properties;
		mutable vector<string> storage_locations;
		mutable mutex recording;
	};
	optional_ptr<const AccessScope> access_scope;
	optional_ptr<const StatementProperties> planned_properties;

	SessionSecurity security;

	class AccessScopeGuard {
	public:
		AccessScopeGuard(optional_ptr<ClientContext> context_p, const AccessScope &scope)
		    : context(context_p && (scope.during_execution || !context_p->ActiveStatementProperties()) ? context_p
		                                                                                               : nullptr),
		      previous(context ? context->access_scope : nullptr) {
			if (context) {
				context->access_scope = &scope;
			}
		}
		~AccessScopeGuard() {
			if (context) {
				context->access_scope = previous;
			}
		}
		AccessScopeGuard(const AccessScopeGuard &) = delete;
		AccessScopeGuard &operator=(const AccessScopeGuard &) = delete;

	private:
		optional_ptr<ClientContext> context;
		optional_ptr<const AccessScope> previous;
	};

	bool SecretsVisible() const {
		return !access_scope || !access_scope->role || access_scope->role->is_superuser;
	}
	DUCKDB_API bool FileSecretsVisible() const;

public:
	//! Connect this client to a remote-style AttachedDatabase. Subsequent non-control SQL routes via
	//! Catalog::GetConnectFunctionName. Use DisconnectFromCatalog() to revert to LOCAL.
	DUCKDB_API void ConnectToCatalog(const shared_ptr<AttachedDatabase> &target);
	//! Clear any active CONNECT; subsequent SQL goes through the normal DuckDB pipeline.
	DUCKDB_API void DisconnectFromCatalog();
	//! True iff a CONNECT is currently active (even if the target was detached out from under us).
	DUCKDB_API bool IsConnected() const {
		return is_connected;
	}
	//! Resolve the currently-connected AttachedDatabase. Returns nullptr if not connected or if the
	//! target has been detached out from under us (in that case IsConnected() is still true — call it
	//! directly to disambiguate "never connected" from "was connected, target was detached elsewhere").
	DUCKDB_API shared_ptr<AttachedDatabase> TryGetConnectedCatalog() const;

	bool HasActiveTransaction() const {
		return transaction.HasActiveTransaction();
	}
	MetaTransaction &ActiveTransaction() {
		return transaction.ActiveTransaction();
	}

	DUCKDB_API optional_ptr<const StatementProperties> ActiveStatementProperties() const;
	DUCKDB_API void WarnUser(const string &message, std::string_view subtype = {});

	DUCKDB_API void CheckFileAccess(const string &path, RoleCapability sufficient);

	//! Interrupts the running query. Async-signal-safe: sets a flag and nothing else
	DUCKDB_API void InterruptFromSignal();
	DUCKDB_API void Interrupt();
	DUCKDB_API bool IsInterrupted() const;
	DUCKDB_API void ClearInterrupt();
	//! Suppress all further interrupts for the current query (called after irreversible operations like COMMIT)
	DUCKDB_API void SuppressInterrupts();
	DUCKDB_API void CancelTransaction();

	//! Check for interrupt or timeout, throws InterruptException if triggered
	DUCKDB_API void InterruptCheck() const;
	//! Whether InterruptCheck would throw
	DUCKDB_API bool InterruptPending() const;

	template <typename F>
	void Await(const F &condition) {
		if (condition()) {
			return;
		}
		auto ready = [&] {
			return condition() || IsInterrupted();
		};
		Block(absl::Condition(&ready));
	}
	DUCKDB_API static mutex &AwaitMutex();
	DUCKDB_API static void Notify();

	//! Enable query profiling
	DUCKDB_API void EnableProfiling();
	//! Disable query profiling
	DUCKDB_API void DisableProfiling();

	//! Blocking. Runs the query to completion and returns its handle. The result is retained
	DUCKDB_API unique_ptr<QueryResult> Query(std::string_view query, QueryParameters query_parameters);
	DUCKDB_API unique_ptr<QueryResult> Query(unique_ptr<SQLStatement> statement, QueryParameters query_parameters);
	//! As above, in the given result format
	DUCKDB_API unique_ptr<QueryResult> Query(std::string_view query, shared_ptr<ResultFormat> format);
	DUCKDB_API unique_ptr<QueryResult> Query(unique_ptr<SQLStatement> statement, shared_ptr<ResultFormat> format);

	//! Non-blocking. Submits the query and returns its handle. The engine runs it iff threads - external_threads > 0,
	//! but produces no data until the caller either calls a materializing method on the handle or opens a
	//! QueryResultStream on it. The query may only contain a single statement.
	DUCKDB_API unique_ptr<QueryResult> Submit(std::string_view query, const QueryParameters &query_parameters);
	//! Non-blocking. As above, for a parsed statement
	DUCKDB_API unique_ptr<QueryResult> Submit(unique_ptr<SQLStatement> statement,
	                                          const QueryParameters &query_parameters);
	//! Non-blocking. As above, in the given result format
	DUCKDB_API unique_ptr<QueryResult> Submit(std::string_view query, shared_ptr<ResultFormat> format);
	DUCKDB_API unique_ptr<QueryResult> Submit(unique_ptr<SQLStatement> statement, shared_ptr<ResultFormat> format);

	//! Non-blocking. As above, for bound parameter values
	DUCKDB_API unique_ptr<QueryResult> Submit(unique_ptr<SQLStatement> statement,
	                                          identifier_map_t<BoundParameterData> &values,
	                                          QueryParameters query_parameters);
	DUCKDB_API unique_ptr<QueryResult> Submit(std::string_view query, identifier_map_t<BoundParameterData> &values,
	                                          QueryParameters query_parameters);

	//! Blocking. Runs a statement that was generated internally rather than parsed from user SQL. Statement
	//! verification is skipped, and the client context lock is held for the entire duration of the query.
	DUCKDB_API unique_ptr<QueryResult> RunInternalStatement(unique_ptr<SQLStatement> statement,
	                                                        const QueryParameters &parameters);
	//! Non-blocking. Same as RunInternalStatement, but returns the handle of the submitted query, which the caller
	//! drives
	DUCKDB_API unique_ptr<QueryResult> SubmitInternalStatement(unique_ptr<SQLStatement> statement,
	                                                           const QueryParameters &parameters);

	//! Destroy the client context
	DUCKDB_API void Destroy();

	//! Get the table info of a specific table, or nullptr if it cannot be found.
	DUCKDB_API unique_ptr<TableDescription> TableInfo(const Identifier &database_name, const Identifier &schema_name,
	                                                  const Identifier &table_name);
	//! Get the table info of a specific table, or nullptr if it cannot be found. Uses INVALID_CATALOG.
	DUCKDB_API unique_ptr<TableDescription> TableInfo(const Identifier &schema_name, const Identifier &table_name);
	//! Executes a query with the given collection "attached" to the query using a CTE.
	DUCKDB_API void Append(unique_ptr<SQLStatement> stmt);
	//! Appends a ColumnDataCollection to the described table.
	DUCKDB_API void Append(TableDescription &description, ColumnDataCollection &collection);

	//! Try to bind a relation in the current client context; either throws an exception or fills the result_columns
	//! list with the set of returned columns
	DUCKDB_API void TryBindRelation(Relation &relation, vector<ColumnDefinition> &result_columns);

	//! Internal function for try bind relation. It does not require a client-context lock.
	DUCKDB_API void InternalTryBindRelation(Relation &relation, vector<ColumnDefinition> &result_columns);

	//! Non-blocking. Submits a relation and returns its handle
	DUCKDB_API unique_ptr<QueryResult> Submit(const shared_ptr<Relation> &relation,
	                                          const QueryParameters &query_parameters);
	//! Blocking. Runs a relation to completion and returns its handle
	DUCKDB_API unique_ptr<QueryResult> Execute(const shared_ptr<Relation> &relation);

	//! Prepare a query. Optional `parameter_type_hints` declares
	//! per-parameter bind types (e.g. PG protocol Parse OIDs) without supplying
	//! a value -- the slot remains a real parameter and is re-bound at Execute.
	//! Identifiers use the same scheme as named_param_map (positional "1",
	//! "2", ... or named).
	DUCKDB_API unique_ptr<PreparedStatement>
	Prepare(std::string_view query,
	        optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints = nullptr);
	//! Directly prepare a SQL statement
	DUCKDB_API unique_ptr<PreparedStatement>
	Prepare(unique_ptr<SQLStatement> statement,
	        optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints = nullptr,
	        optional_ptr<const Identifier> name = nullptr);
	DUCKDB_API unique_ptr<PreparedStatement>
	Replan(const shared_ptr<PreparedStatementEntry> &entry, unique_ptr<SQLStatement> statement,
	       optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints = nullptr);
	DUCKDB_API unique_ptr<PreparedStatement>
	PrepareCustomPlan(const shared_ptr<PreparedStatementEntry> &entry, unique_ptr<SQLStatement> statement,
	                  optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints = nullptr);
	//! Deallocate the prepared statement with the given name - does nothing if it does not exist
	DUCKDB_API void RemovePreparedStatement(const string &name);
	DUCKDB_API shared_ptr<PreparedStatementEntry> RegisterPreparedStatement(const Identifier &name,
	                                                                        unique_ptr<SQLStatement> statement);
	DUCKDB_API static bool IsPreparedStatementHandle(const Identifier &name);
	//! Bind a statement and return its signature, without building a PreparedStatement, optimizing, or
	//! executing. Read-only: binding touches no in-flight query state, so a live result survives. Throws on error.
	DUCKDB_API StatementSignature BindStatement(unique_ptr<SQLStatement> statement);

	//! Gets current percentage of the query's progress, returns 0 in case the progress bar is disabled.
	DUCKDB_API QueryProgress GetQueryProgress();

	//! Register function in the temporary schema
	DUCKDB_API void RegisterFunction(CreateFunctionInfo &info);

	//! Iterate a query's statements as a StatementIterator (iterator-style API). The caller drives
	//! Peek() + GetStatement() to walk through ready-to-execute statements one by one
	DUCKDB_API StatementIterator IterateStatements(std::string_view query, bool wrap_multi = true);

	//! Preprocess a peel of parse-facing statements into engine-facing ones (PRAGMA reparse,
	//! MULTI_STATEMENT unpack, transaction wrapping), replacing `buffer` in place. Acquires the
	//! context lock internally when `lock` is null (callers that do not already hold it, e.g. the
	//! shell). Drives StatementIterator's preprocessing.
	DUCKDB_API void PreprocessStatements(vector<unique_ptr<SQLStatement>> &buffer,
	                                     optional_ptr<ClientContextLock> lock = nullptr, bool wrap_multi = true);

	//! Extract the logical plan of a query
	DUCKDB_API unique_ptr<LogicalOperator> ExtractPlan(std::string_view query);

	//! Runs a function with a valid transaction context, potentially starting a transaction if the context is in auto
	//! commit mode.
	DUCKDB_API void RunFunctionInTransaction(const std::function<void(void)> &fun,
	                                         bool requires_valid_transaction = true);
	//! Same as RunFunctionInTransaction, but does not obtain a lock on the client context or check for validation
	DUCKDB_API void RunFunctionInTransactionInternal(ClientContextLock &lock, const std::function<void(void)> &fun,
	                                                 bool requires_valid_transaction = true);

	//! Equivalent to CURRENT_SETTING(key) SQL function.
	DUCKDB_API SettingLookupResult TryGetCurrentSetting(const RoleAccess &role, const Identifier &key, Value &result);
	DUCKDB_API SettingLookupResult TryGetCurrentSetting(NoCheckTag, const Identifier &key, Value &result) const;
	[[deprecated("Pass NoCheck, or the role that reads the setting")]] SettingLookupResult
	TryGetCurrentSetting(const Identifier &key, Value &result) const {
		return TryGetCurrentSetting(NoCheck, key, result);
	}
	DUCKDB_API SettingLookupResult TryGetFileSetting(const Identifier &key, Value &result) const;
	//! Typed variant, leaves result untouched if not found
	template <class TYPE>
	SettingLookupResult TryGetCurrentSetting(NoCheckTag, const Identifier &key, TYPE &result) const {
		Value output;
		auto lookup_result = TryGetCurrentSetting(NoCheck, key, output);
		if (lookup_result) {
			result = output.GetValue<TYPE>();
		}
		return lookup_result;
	}
	template <class TYPE>
	[[deprecated("Pass NoCheck, or the role that reads the setting")]] SettingLookupResult
	TryGetCurrentSetting(const Identifier &key, TYPE &result) const {
		return TryGetCurrentSetting(NoCheck, key, result);
	}
	//! Returns the value of the current setting set by the user - if the user has set it.
	DUCKDB_API SettingLookupResult TryGetCurrentUserSetting(idx_t setting_index, Value &result) const;

	//! Whether or not the given result object is the connection's open result
	DUCKDB_API bool IsActiveResult(ClientContextLock &lock, BaseQueryResult &result);

	//! Returns the current executor
	Executor &GetExecutor();

	const shared_ptr<SchedulerAccount> &GetSchedulerAccount() const {
		return scheduler_account;
	}
	DUCKDB_API void SetSchedulerAccount(shared_ptr<SchedulerAccount> account);

	//! Return the current logger
	Logger &GetLogger() const;

	//! Returns the current query string (if any)
	const string &GetCurrentQuery();

	connection_t GetConnectionId() const;

	//! Fetch the set of tables names of the query.
	//! Returns the fully qualified, escaped table names, if qualified is set to true,
	//! else returns the not qualified, not escaped table names.
	DUCKDB_API unordered_set<string> GetTableNames(std::string_view query, const bool qualified = false);

	DUCKDB_API ClientProperties GetClientProperties();

	//! Returns true if execution of the current query is finished
	DUCKDB_API bool ExecutionIsFinished();

	//! Process an error for display to the user
	DUCKDB_API void ProcessError(ErrorData &error, std::string_view query) const;

	DUCKDB_API LogicalType ParseLogicalType(const string &type);

private:
	friend class Parser;
	friend class ParseIterator;
	ParserOptions GetParserOptions();

	DUCKDB_API void Block(const absl::Condition &ready);

	//! Runs a transaction statement without going through the local query processing pipeline.
	void RunTransactionStatement(const TransactionInfo &info);
	//! Same as RunTransactionStatement, but does not obtain a lock or route CONNECT statements.
	void RunTransactionStatementInternal(const TransactionInfo &info);

	//! Submits a query to the database and returns its handle
	unique_ptr<QueryResult> SubmitInternal(ClientContextLock &lock, unique_ptr<SQLStatement> statement,
	                                       const QueryParameters &parameters, bool verify = true);
	//! Drives a submitted query to completion and retains its result
	unique_ptr<QueryResult> CompleteInternal(ClientContextLock &lock, unique_ptr<QueryResult> result);
	//! Drives a query whose collector builds its own result object, and hands that object out. Null
	//! when the query failed: the error is on the handle
	unique_ptr<QueryResult> CompleteDelegatedInternal(ClientContextLock &lock, QueryResult &result);

	//! Parse statements from a query
	vector<unique_ptr<SQLStatement>> ParseStatementsInternal(ClientContextLock &lock, std::string_view query);
	void StatementVerification(ClientContextLock &lock, unique_ptr<SQLStatement> &statement,
	                           QueryParameters query_parameters);

	void InitialCleanup(ClientContextLock &lock);
	//! Internal clean up, does not lock. Caller must hold the context_lock.
	void CleanupInternal(ClientContextLock &lock, BaseQueryResult *result = nullptr,
	                     bool invalidate_transaction = false);
	unique_ptr<QueryResult> SubmitStatement(ClientContextLock &lock, unique_ptr<SQLStatement> statement,
	                                        const QueryParameters &parameters);
	unique_ptr<QueryResult> SubmitPreparedStatementInternal(ClientContextLock &lock,
	                                                        shared_ptr<PreparedStatementData> statement_data_p,
	                                                        const QueryParameters &parameters);
	void CheckIfPreparedStatementIsExecutable(PreparedStatementData &statement);

	//! Internally prepare a SQL statement. Caller must hold the context_lock.
	shared_ptr<PreparedStatementData> CreatePreparedStatement(ClientContextLock &lock,
	                                                          unique_ptr<SQLStatement> statement,
	                                                          const QueryParameters &parameters);
	unique_ptr<QueryResult> SubmitStatementInternal(ClientContextLock &lock, unique_ptr<SQLStatement> statement,
	                                                const QueryParameters &parameters);
	unique_ptr<QueryResult> RunStatementInternal(ClientContextLock &lock, unique_ptr<SQLStatement> statement,
	                                             const QueryParameters &parameters, bool verify = true);
	unique_ptr<PreparedStatement>
	PrepareInternal(ClientContextLock &lock, unique_ptr<SQLStatement> statement,
	                optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints = nullptr,
	                optional_ptr<const Identifier> name = nullptr);
	unique_ptr<PreparedStatement>
	PrepareOf(const shared_ptr<PreparedStatementEntry> &entry, unique_ptr<SQLStatement> statement,
	          optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints, bool custom);
	void LogQueryInternal(ClientContextLock &lock, std::string_view query);

	unique_ptr<ClientContextLock> LockContext();

	void BeginQueryInternal(ClientContextLock &lock, const SQLStatement &statement);
	ErrorData EndQueryInternal(ClientContextLock &lock, bool success, bool invalidate_transaction,
	                           optional_ptr<ErrorData> previous_error);

	//! Wait until a task is available to execute
	void WaitForTask(ClientContextLock &lock, BaseQueryResult &result);
	//! Run one partial task slice of the open result on the calling thread
	QueryResultState ExecuteTaskInternal(ClientContextLock &lock, BaseQueryResult &result,
	                                     std::function<void()> on_reschedule_arg = {});
	//! Report the execution state of the open result without running any task
	QueryResultState PollInternal(ClientContextLock &lock, BaseQueryResult &result);
	//! Record the error on the result, end the query and report EXECUTION_ERROR
	QueryResultState FailQueryInternal(ClientContextLock &lock, BaseQueryResult &result, ErrorData error);
	void UpdateProgressInternal(QueryResultState state);
	//! Stops GetQueryProgress from reading the active statement's progress bar, before the bar or its executor goes
	void StopReadingProgressInternal();

	unique_ptr<QueryResult> SubmitInternal(ClientContextLock &, const shared_ptr<Relation> &relation,
	                                       const QueryParameters &query_parameters);

	template <class T>
	unique_ptr<T> ErrorResult(ErrorData error, std::string_view query = {});

	shared_ptr<PreparedStatementData> CreatePreparedStatementInternal(ClientContextLock &lock,
	                                                                  unique_ptr<SQLStatement> statement,
	                                                                  const QueryParameters &parameters);

	bool ErrorInvalidatesTransaction(ExceptionType type);

private:
	//! Lock on using the ClientContext in parallel
	mutex context_lock;
	//! The currently active query context
	unique_ptr<ActiveQueryContext> active_query;
	//! The current query progress
	QueryProgress query_progress;
	mutex query_progress_lock;
	//! The running statement's progress bar when nothing prints it, guarded by query_progress_lock: GetQueryProgress
	//! computes its progress when read
	optional_ptr<ProgressBar> read_progress_bar;
	//! The connection corresponding to this client context
	connection_t connection_id;
	atomic<idx_t> binding_generation {0};
	//! Routing target for SQL execution while CONNECT-ed (CONNECT/DISCONNECT). When is_connected is
	//! true and connected_to_database can be locked, the chokepoint dispatches non-control SQL via
	//! `Catalog::RemoteExecute(string)` and wraps the returned TableRef into a SelectStatement.
	weak_ptr<AttachedDatabase> connected_to_database;
	bool is_connected = false;
	shared_ptr<SchedulerAccount> scheduler_account;
};

class ClientContextLock {
public:
	explicit ClientContextLock(mutex &context_lock) : client_guard(context_lock) {
	}

	~ClientContextLock() {
	}

private:
	lock_guard<mutex> client_guard;
};

} // namespace duckdb
