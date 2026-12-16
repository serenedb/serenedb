#include "iresearch/main/client_context.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/permissions.hpp"
#include <chrono>
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/progress_bar/progress_bar.hpp"
#include "iresearch/common/serializer/buffered_file_writer.hpp"
#include "iresearch/common/time_point.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/execution/column_binding_resolver.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/main/appender.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context_file_opener.hpp"
#include "iresearch/main/active_query_context.hpp"
#include "iresearch/main/client_context_state.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/statement_iterator.hpp"
#include "iresearch/main/error_manager.hpp"
#include "iresearch/main/parse_iterator.hpp"
#include "iresearch/main/prepared_statement_data.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/parsed_data/create_function_info.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/execute_statement.hpp"
#include "iresearch/parser/statement/explain_statement.hpp"
#include "iresearch/parser/statement/prepare_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/logical_plan_verifier.hpp"
#include "iresearch/planner/planner.hpp"
#include "iresearch/common/enums/current_transaction_state.hpp"
#include "iresearch/planner/statement_preprocessor.hpp"
#include "iresearch/transaction/meta_transaction.hpp"
#include "iresearch/transaction/transaction_context.hpp"
#include "iresearch/transaction/transaction_manager.hpp"
#include "iresearch/logging/log_type.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/main/result_format.hpp"
#include "iresearch/main/result_set_manager.hpp"
#include "iresearch/parser/statement/transaction_statement.hpp"
#include "iresearch/main/prepared_statement.hpp"

#ifdef __APPLE__
#include <sys/sysctl.h>

// code adapted from Apple's example
// https://developer.apple.com/documentation/apple-silicon/about-the-rosetta-translation-environment#Determine-Whether-Your-App-Is-Running-as-a-Translated-Binary
static bool OsxRosettaIsActive() {
	int ret = 0;
	size_t size = sizeof(ret);
	if (sysctlbyname("sysctl.proc_translated", &ret, &size, NULL, 0)) {
		return false;
	}
	return ret == 1;
}

#endif

namespace duckdb {

#ifdef DEBUG
struct DebugClientContextState : public ClientContextState {
	~DebugClientContextState() override {
		if (Exception::UncaughtException()) {
			return;
		}
		D_ASSERT(!active_transaction);
		D_ASSERT(!active_query);
	}

	bool active_transaction = false;
	bool active_query = false;

	void QueryBegin(ClientContext &context) override {
		if (active_query) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("DebugClientContextState::QueryBegin called when a query is already active"));
		}
		active_query = true;
	}
	void QueryEnd(ClientContext &context) override {
		if (!active_query) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("DebugClientContextState::QueryEnd called when no query is active"));
		}
		active_query = false;
	}
	void TransactionBegin(MetaTransaction &transaction, ClientContext &context) override {
		if (active_transaction) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("DebugClientContextState::TransactionBegin called when a transaction is already active"));
		}
		active_transaction = true;
	}
	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override {
		if (!active_transaction) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("DebugClientContextState::TransactionCommit called when no transaction is active"));
		}
		active_transaction = false;
	}
	void TransactionRollback(MetaTransaction &transaction, ClientContext &context) override {
		if (!active_transaction) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("DebugClientContextState::TransactionRollback called when no transaction is active"));
		}
		active_transaction = false;
	}
#ifdef DUCKDB_DEBUG_REBIND
	RebindQueryInfo OnPlanningError(ClientContext &context, SQLStatement &statement, ErrorData &error) override {
		return RebindQueryInfo::ATTEMPT_TO_REBIND;
	}
	RebindQueryInfo OnFinalizePrepare(ClientContext &context, PreparedStatementData &prepared,
	                                  PreparedStatementMode mode) override {
		if (mode == PreparedStatementMode::PREPARE_AND_EXECUTE) {
			return RebindQueryInfo::ATTEMPT_TO_REBIND;
		}
		return RebindQueryInfo::DO_NOT_REBIND;
	}
	RebindQueryInfo OnRebindPreparedStatement(ClientContext &context, BindPreparedStatementCallbackInfo &info,
	                                          RebindQueryInfo current_rebind) override {
		return RebindQueryInfo::ATTEMPT_TO_REBIND;
	}
#endif
};
#endif

ClientContext::ClientContext(std::shared_ptr<DatabaseInstance> database,
                             std::shared_ptr<AttachedDatabase> shared_temporary_objects)
    : db(std::move(database)), interrupt_state(ClientInterruptState::NOT_INTERRUPTED), transaction(*this),
      connection_id(DConstants::INVALID_INDEX),
      scheduler_account(TaskScheduler::GetScheduler(*db).CreateAccount(SchedulerClass::FOREGROUND)) {
	registered_state = std::make_unique<RegisteredStateManager>();
#ifdef DEBUG
	registered_state->GetOrCreate<DebugClientContextState>("debug_client_context_state");
#endif
	LoggingContext context(LogContextScope::CONNECTION);
	logger = db->GetLogManager().CreateLogger(context, log_config);
	client_data = std::make_unique<ClientData>(*this, std::move(shared_temporary_objects));

#ifdef __APPLE__
	if (OsxRosettaIsActive()) {
		DUCKDB_LOG_WARNING(*this, "OSX binary translation ('Rosetta') detected. Running DuckDB through Rosetta will "
		                          "cause a significant performance degradation. DuckDB is available natively on Apple "
		                          "silicon, please download an appropriate binary here: https://duckdb.org/install/");
	}
#endif
}

ClientContext::~ClientContext() {
	if (Exception::UncaughtException()) {
		return;
	}
	// destroy the client context and rollback if there is an active transaction
	// but only if we are not destroying this client context as part of an exception stack unwind
	Destroy();
}

std::unique_ptr<ClientContextLock> ClientContext::LockContext() {
	return std::make_unique<ClientContextLock>(context_lock);
}

void ClientContext::ConnectToCatalog(const std::shared_ptr<AttachedDatabase> &target) {
	D_ASSERT(target);
	// Pre-flight: Supports(RemoteCapability::CONNECT) is the capability declaration; catalogs that
	// return true MUST implement RemoteExecute(string). Validation runs before mutation so a throw
	// leaves the client unbound.
	if (!target->GetCatalog().Supports(RemoteCapability::CONNECT)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Database ", SQLQuotedIdentifier::ToString(target->GetName()), " does not support CONNECT"));
	}
	connected_to_database = target;
	is_connected = true;
}

void ClientContext::DisconnectFromCatalog() {
	connected_to_database.reset();
	is_connected = false;
}

std::shared_ptr<AttachedDatabase> ClientContext::TryGetConnectedCatalog() const {
	if (!is_connected) {
		return nullptr;
	}
	return AttachedDatabase::TryGetReference(connected_to_database);
}

//! True if `type` is a CONNECT control statement that must execute against LOCAL even while a
//! CONNECT binding is active (i.e. the chokepoint must let it fall through, not rewrite it).
static bool IsConnectControlStatement(StatementType type) {
	return type == StatementType::CONNECT_STATEMENT || type == StatementType::DISCONNECT_STATEMENT;
}

//! Wrap a TableRef returned from Catalog::RemoteExecute into `SELECT * FROM <ref>` for the chokepoint.
static std::unique_ptr<SQLStatement> WrapAsSelect(std::unique_ptr<TableRef> from_ref) {
	auto select_node = std::make_unique<SelectNode>();
	select_node->select_list.push_back(std::make_unique<StarExpression>());
	select_node->from_table = std::move(from_ref);

	auto select_stmt = std::make_unique<SelectStatement>();
	select_stmt->node = std::move(select_node);
	return std::move(select_stmt);
}

void ClientContext::Destroy() {
	auto lock = LockContext();
	if (transaction.HasActiveTransaction()) {
		transaction.ResetActiveQuery();
		if (!transaction.IsAutoCommit()) {
			transaction.Rollback(nullptr);
		}
	}
	CleanupInternal(*lock);
}

void ClientContext::ProcessError(ErrorData &error, std::string_view query) const {
	error.FinalizeError();
	if (Settings::Get<ErrorsAsJSONSetting>(*this)) {
		error.ConvertErrorToJSON();
	} else {
		error.AddErrorLocation(query);
	}
}

template <class T>
std::unique_ptr<T> ClientContext::ErrorResult(ErrorData error, std::string_view query) {
	bool invalidates_transaction = true;
	if (!ErrorInvalidatesTransaction(error.Code())) {
		// standard exceptions don't invalidate the transaction
		invalidates_transaction = false;
	} else if (Exception::InvalidatesDatabase(error.Type())) {
		auto &db_instance = DatabaseInstance::GetDatabase(*this);
		ValidChecker::Invalidate(db_instance, error.RawMessage());
	}
	if (invalidates_transaction && HasActiveTransaction()) {
		ValidChecker::Invalidate(ActiveTransaction(), error.RawMessage());
	}

	ProcessError(error, query);
	return std::make_unique<T>(std::move(error));
}

Logger &ClientContext::GetLogger() const {
	return *logger;
}

connection_t ClientContext::GetConnectionId() const {
	return connection_id;
}

static bool IsExplainAnalyze(ClientContext &context, SQLStatement *statement) {
	if (statement && statement->type == StatementType::EXECUTE_STATEMENT) {
		auto &prepared_statements = ClientData::Get(context).prepared_statements;
		auto entry = prepared_statements.find(statement->Cast<ExecuteStatement>().name);
		statement = entry == prepared_statements.end() ? nullptr : entry->second->plan->unbound_statement.get();
	}
	if (!statement) {
		return false;
	}
	if (statement->type != StatementType::EXPLAIN_STATEMENT) {
		return false;
	}
	auto &explain = statement->Cast<ExplainStatement>();
	return explain.explain_type == ExplainType::EXPLAIN_ANALYZE;
}

std::shared_ptr<PreparedStatementData> ClientContext::CreatePreparedStatementInternal(ClientContextLock &lock,
                                                                                 std::unique_ptr<SQLStatement> statement,
                                                                                 const QueryParameters &parameters) {
	StatementType statement_type = statement->type;
	auto result = std::make_shared<PreparedStatementData>(statement_type);

	auto &profiler = QueryProfiler::Get(*this);
	profiler.StartQuery(statement->query, IsExplainAnalyze(*this, statement.get()));
	Planner logical_planner(*this);
	if (parameters.statement_args) {
		auto &parameter_values = *parameters.statement_args;
		for (auto &value : parameter_values) {
			logical_planner.parameter_data.emplace(value.first, BoundParameterData(value.second));
		}
	}
	{
		auto planner_timer = profiler.StartTimer<MetricPlannerTotalTime>();
		logical_planner.CreatePlan(std::move(statement));
		D_ASSERT(logical_planner.plan || !logical_planner.properties.bound_all_parameters);
	}

	const auto previous_properties = planned_properties;
	planned_properties = &logical_planner.properties;
	absl::Cleanup restore_properties = [&]() noexcept {
		planned_properties = previous_properties;
	};
	if (logical_planner.properties.bound_all_parameters) {
		OnBoundPlan(*logical_planner.binder, *logical_planner.plan);
		logical_planner.Optimize();
	}
	auto logical_plan = std::move(logical_planner.plan);
	// extract the result column names from the plan
	result->properties = logical_planner.properties;
	result->names = logical_planner.names;
	result->types = logical_planner.types;
	result->value_map = std::move(logical_planner.value_map);
	if (!logical_planner.properties.bound_all_parameters) {
		// not all parameters were bound - return
		return result;
	}

	// Convert the logical query plan into a physical query plan.
	{
		auto physical_timer = profiler.StartTimer<MetricPhysicalPlannerTotalTime>();
		PhysicalPlanGenerator physical_planner(*this);
		result->physical_plan = physical_planner.Plan(std::move(logical_plan));
	}
	D_ASSERT(result->physical_plan);
	return result;
}

std::shared_ptr<PreparedStatementData> ClientContext::CreatePreparedStatement(ClientContextLock &lock,
                                                                         std::unique_ptr<SQLStatement> statement,
                                                                         const QueryParameters &parameters) {
	// check if any client context state could request a rebind
	bool can_request_rebind = false;
	if (statement->type != StatementType::LOGICAL_PLAN_STATEMENT) {
		for (auto &state : registered_state->States()) {
			if (state->CanRequestRebind()) {
				can_request_rebind = true;
			}
		}
	}
	if (can_request_rebind) {
		bool rebind = false;
		// if any registered state can request a rebind we do the binding on a copy first
		std::shared_ptr<PreparedStatementData> result;
		try {
			result = CreatePreparedStatementInternal(lock, statement->Copy(), parameters);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			// check if any registered client context state wants to try a rebind
			for (auto &state : registered_state->States()) {
				auto info = state->OnPlanningError(*this, *statement, error);
				if (info == RebindQueryInfo::ATTEMPT_TO_REBIND) {
					rebind = true;
				}
			}
			if (!rebind) {
				throw;
			}
		}
		if (result) {
			D_ASSERT(!rebind);
			for (auto &state : registered_state->States()) {
				auto info = state->OnFinalizePrepare(*this, *result, PreparedStatementMode::PREPARE_AND_EXECUTE);
				if (info == RebindQueryInfo::ATTEMPT_TO_REBIND) {
					rebind = true;
				}
			}
		}
		if (!rebind) {
			return result;
		}
		// an extension wants to do a rebind - do it once
	}

	return CreatePreparedStatementInternal(lock, std::move(statement), parameters);
}

QueryProgress ClientContext::GetQueryProgress() {
	absl::MutexLock guard(query_progress_lock);
	if (read_progress_bar) {
		try {
			read_progress_bar->Update(false);
			query_progress = read_progress_bar->GetDetailedQueryProgress();
		} catch (std::exception &) {
			query_progress.Initialize();
		}
	}
	return query_progress;
}

void ClientContext::CheckIfPreparedStatementIsExecutable(PreparedStatementData &statement) {
	if (ValidChecker::IsInvalidated(ActiveTransaction()) && statement.properties.requires_valid_transaction) {
		THROW_SQL_ERROR_FROM_DATA(ErrorManager::InvalidatedTransaction(*this));
	}

	auto &meta_transaction = MetaTransaction::Get(*this);
	auto &manager = DatabaseManager::Get(*this);
	for (auto &it : statement.properties.modified_databases) {
		auto &modified_database = it.first;
		auto entry = manager.GetDatabase(*this, modified_database);
		if (!entry) {
			// database has been detached
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
			                ERR_MSG("Database ", SQLQuotedIdentifier::ToString(modified_database), " not found"));
		}
		if (entry->IsReadOnly()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
			                ERR_MSG("Cannot execute statement of type \"", StatementTypeToString(statement.statement_type),
			                        "\" on database ", SQLQuotedIdentifier::ToString(modified_database),
			                        " which is attached in read-only mode!"));
		}
		meta_transaction.ModifyDatabase(*entry, it.second.modifications);
	}
}

bool ClientContext::ErrorInvalidatesTransaction(int sqlstate) {
	switch (transaction.GetInvalidationPolicy()) {
	case TransactionInvalidationPolicy::STANDARD_POLICY:
	case TransactionInvalidationPolicy::ALL_ERRORS_INVALIDATE_TRANSACTION:
		return true;
	default:
		return Exception::InvalidatesTransaction(sqlstate);
	}
}

StatementIterator ClientContext::IterateStatements(std::string_view query, bool wrap_multi) {
	// The iterator yields ready-to-execute (engine-facing) statements: PRAGMA reparse,
	// MULTI_STATEMENT unpack and transaction wrapping per peel — matches the eager API users expect.
	// Callers that want raw parse-facing statements and drive their own preprocessing construct a
	// ParseIterator directly (e.g. Query / ParseStatementsInternal below, which hold the lock).
	return StatementIterator(ParseIterator(*this, query), wrap_multi);
}

void ClientContext::PreprocessStatements(std::vector<std::unique_ptr<SQLStatement>> &buffer, optional_ptr<ClientContextLock> lock,
                                         bool wrap_multi) {
	// Acquire our own lock if the caller doesn't hold one (e.g. the shell); own_lock keeps it alive
	// for the duration of the preprocess pass.
	std::unique_ptr<ClientContextLock> own_lock;
	if (!lock) {
		own_lock = LockContext();
		lock = own_lock.get();
	}
	StatementPreprocessor preprocessor(*this);
	const CurrentTransactionState transaction_state =
	    transaction.HasActiveTransaction() ? IN_ACTIVE_TRANSACTION : NOT_IN_ACTIVE_TRANSACTION;
	preprocessor.Preprocess(*lock, buffer, transaction_state, wrap_multi);
}

std::vector<std::unique_ptr<SQLStatement>> ClientContext::ParseStatementsInternal(ClientContextLock &lock,
                                                                        std::string_view query) {
	try {
		QueryProfiler::Get(*this).StartQuery(query);

		// Drain the lazy iterator into a vector for callers that want the eager shape.
		StatementIterator iterator {ParseIterator(*this, query)};
		std::vector<std::unique_ptr<SQLStatement>> result;
		while (iterator.Peek()) {
			auto stmt = iterator.GetStatementForExecutionWithLock(lock);
			if (!stmt) {
				continue; // a peel that preprocessing swallowed
			}
			result.push_back(std::move(stmt));
		}
		return result;
	} catch (std::exception &ex) {
		auto error = ErrorData(ex);
		ProcessError(error, query);
		error.Throw();
	}
}

std::unique_ptr<LogicalOperator> ClientContext::ExtractPlan(std::string_view query) {
	auto lock = LockContext();

	auto statements = ParseStatementsInternal(*lock, query);
	if (statements.size() != 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("ExtractPlan can only prepare a single statement"));
	}

	std::unique_ptr<LogicalOperator> plan;
	RunFunctionInTransactionInternal(*lock, [&]() {
		Planner planner(*this);
		planner.CreatePlan(std::move(statements[0]));
		D_ASSERT(planner.plan);

		plan = std::move(planner.plan);

		Optimizer optimizer(*planner.binder, *this);
		plan = optimizer.Optimize(std::move(plan));

		ColumnBindingResolver resolver;
		LogicalPlanVerifier::Verify(*this, *plan);
		resolver.VisitOperator(*plan);

		plan->ResolveOperatorTypes();
	});
	return plan;
}

//! Snapshot the metadata that the PreparedStatement handle exposes to the user
static PreparedStatementInfo GetPreparedStatementInfo(PreparedStatementData &data) {
	PreparedStatementInfo info;
	info.names = data.names;
	info.types = data.types;
	info.statement_type = data.statement_type;
	info.properties = data.properties;
	if (data.unbound_statement) {
		info.named_param_map = data.unbound_statement->named_param_map;
	}
	for (auto &entry : data.value_map) {
		LogicalType parameter_type;
		if (data.TryGetType(entry.first, parameter_type)) {
			info.parameter_types.emplace(entry.first, std::move(parameter_type));
		}
	}
	return info;
}

static constexpr std::string_view PREPARED_STATEMENT_HANDLE_PREFIX = "duckdb_prepare_internal_";

bool ClientContext::IsPreparedStatementHandle(const Identifier &name) {
	return std::string_view(name.GetIdentifierName()).starts_with(PREPARED_STATEMENT_HANDLE_PREFIX);
}

std::unique_ptr<PreparedStatement>
ClientContext::PrepareInternal(ClientContextLock &lock, std::unique_ptr<SQLStatement> statement,
                               optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints,
                               optional_ptr<const Identifier> name) {
	auto statement_query = statement->query;
	// prepare the statement under a generated name - the returned PreparedStatement only refers to that name
	Identifier handle(absl::StrCat(PREPARED_STATEMENT_HANDLE_PREFIX, UUID::ToString(UUID::GenerateRandomUUID())));
	auto prepare = std::make_unique<PrepareStatement>();
	prepare->name = handle;
	prepare->query = statement_query;
	prepare->stmt_location = statement->stmt_location;
	prepare->statement = std::move(statement);
	if (parameter_type_hints) {
		prepare->parameter_type_hints = *parameter_type_hints;
	}

	QueryParameters parameters;
	parameters.result_eagerness = ResultEagerness::FORCED;
	auto result = RunStatementInternal(lock, std::move(prepare), parameters, false);
	result->ThrowIfError();
	auto &statements = client_data->prepared_statements;
	auto entry = statements.find(handle);
	if (entry == statements.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("PREPARE succeeded but the prepared statement was not registered"));
	}
	auto prepared = entry->second;
	if (name && !statements.try_emplace(*name, prepared).second) {
		statements.erase(handle);
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_PSTATEMENT),
		                ERR_MSG("prepared statement \"", name->GetIdentifierName(), "\" already exists"));
	}
	return std::make_unique<PreparedStatement>(shared_from_this(), handle.GetIdentifierName(), std::move(statement_query),
	                                    GetPreparedStatementInfo(*prepared->plan));
}

std::unique_ptr<PreparedStatement>
ClientContext::Replan(const std::shared_ptr<PreparedStatementEntry> &entry, std::unique_ptr<SQLStatement> statement,
                      optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints) {
	return PrepareOf(entry, std::move(statement), parameter_type_hints, false);
}

std::unique_ptr<PreparedStatement>
ClientContext::PrepareCustomPlan(const std::shared_ptr<PreparedStatementEntry> &entry, std::unique_ptr<SQLStatement> statement,
                                 optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints) {
	return PrepareOf(entry, std::move(statement), parameter_type_hints, true);
}

std::unique_ptr<PreparedStatement>
ClientContext::PrepareOf(const std::shared_ptr<PreparedStatementEntry> &entry, std::unique_ptr<SQLStatement> statement,
                         optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints, bool custom) {
	auto lock = LockContext();
	auto query = statement->query;
	try {
		InitialCleanup(*lock);
		auto prepared = PrepareInternal(*lock, std::move(statement), parameter_type_hints, nullptr);
		auto &handle = client_data->prepared_statements.find(prepared->GetName())->second;
		if (custom) {
			handle->MakeCustomPlanOf(entry);
		} else {
			entry->Replan(std::move(handle->plan));
			handle = entry;
		}
		return prepared;
	} catch (std::exception &ex) {
		return ErrorResult<PreparedStatement>(ErrorData(ex), query);
	}
}

void ClientContext::RemovePreparedStatement(const std::string &name) {
	auto lock = LockContext();
	client_data->prepared_statements.erase(name);
}

std::shared_ptr<PreparedStatementEntry> ClientContext::RegisterPreparedStatement(const Identifier &name,
                                                                            std::unique_ptr<SQLStatement> statement) {
	auto lock = LockContext();
	auto prepared = std::make_shared<PreparedStatementData>(statement->type);
	prepared->unbound_statement = std::move(statement);
	prepared->properties.return_type = StatementReturnType::NOTHING;
	prepared->properties.always_require_rebind = true;
	auto entry = std::make_shared<PreparedStatementEntry>(std::move(prepared));
	if (!client_data->prepared_statements.try_emplace(name, entry).second) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_PSTATEMENT),
		                ERR_MSG("prepared statement \"", name.GetIdentifierName(), "\" already exists"));
	}
	return entry;
}

std::unique_ptr<PreparedStatement>
ClientContext::Prepare(std::unique_ptr<SQLStatement> statement,
                       optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints,
                       optional_ptr<const Identifier> name) {
	auto lock = LockContext();
	// Store the query in case of an error.
	auto query = statement->query;

	// Try to prepare.
	try {
		InitialCleanup(*lock);
		return PrepareInternal(*lock, std::move(statement), parameter_type_hints, name);
	} catch (std::exception &ex) {
		return ErrorResult<PreparedStatement>(ErrorData(ex), query);
	}
}

std::unique_ptr<PreparedStatement>
ClientContext::Prepare(std::string_view query,
                       optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints) {
	auto lock = LockContext();
	// prepare the query
	try {
		InitialCleanup(*lock);

		// first parse the query
		auto statements = ParseStatementsInternal(*lock, query);
		if (statements.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("No statement to prepare!"));
		}
		if (statements.size() > 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Cannot prepare multiple statements at once!"));
		}
		return PrepareInternal(*lock, std::move(statements[0]), parameter_type_hints);
	} catch (std::exception &ex) {
		return ErrorResult<PreparedStatement>(ErrorData(ex), query);
	}
}

std::unique_ptr<QueryResult> ClientContext::SubmitStatementInternal(ClientContextLock &lock,
                                                               std::unique_ptr<SQLStatement> statement,
                                                               const QueryParameters &parameters) {
	// prepare the query for execution
	if (!statement->named_param_map.empty() && parameters.statement_args) {
		PreparedStatement::VerifyParameters(*parameters.statement_args, statement->named_param_map, this);
	} else if (!statement->named_param_map.empty()) {
		identifier_map_t<BoundParameterData> empty_parameters;
		PreparedStatement::VerifyParameters(empty_parameters, statement->named_param_map, this);
	}

	auto prepared = CreatePreparedStatement(lock, std::move(statement), parameters);

	if (!prepared->properties.bound_all_parameters) {
		return ErrorResult<QueryResult>(
		    ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_PARAMETER), ERR_MSG("Not all parameters were bound")));
	}
	// execute the prepared statement
	CheckIfPreparedStatementIsExecutable(*prepared);
	return SubmitPreparedStatementInternal(lock, std::move(prepared), parameters);
}

std::unique_ptr<QueryResult> ClientContext::RunStatementInternal(ClientContextLock &lock, std::unique_ptr<SQLStatement> statement,
                                                            const QueryParameters &parameters, bool verify) {
	auto result = SubmitInternal(lock, std::move(statement), parameters, verify);
	if (result->HasError()) {
		return result;
	}
	return CompleteInternal(lock, std::move(result));
}

//! Whether this statement executes a prepared statement with parameter values supplied through the C/C++ API
static bool HasBoundParameterValues(const SQLStatement &statement) {
	if (statement.type != StatementType::EXECUTE_STATEMENT) {
		return false;
	}
	return !statement.Cast<ExecuteStatement>().bound_values.empty();
}

std::unique_ptr<QueryResult> ClientContext::SubmitStatement(ClientContextLock &lock, std::unique_ptr<SQLStatement> statement,
                                                       const QueryParameters &parameters) {
	// CONNECT chokepoint: when connected, non-control SQL is rewritten in place and falls through to
	// the normal pipeline. No recursion — the rewrite goes through SubmitStatementInternal, not back here.
	if (is_connected) {
		if (!IsConnectControlStatement(statement->type)) {
			// Parameterized prepared statements would need parameter substitution we don't do in v0 — reject.
			// No-param prepared statements have a fully-resolved `query` already, route them.
			if (HasBoundParameterValues(*statement)) {
				return ErrorResult<QueryResult>(
				    ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				               ERR_MSG("Parameterized prepared statements cannot be executed while "
				                       "CONNECT-ed; DISCONNECT first, or run the SQL as a fresh "
				                       "statement to route through the CONNECT binding")),
				    statement->query);
			}
			auto live = TryGetConnectedCatalog();
			if (!live) {
				// Target was detached elsewhere; user must explicitly DISCONNECT to clear is_connected.
				return ErrorResult<QueryResult>(
				    ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
				               ERR_MSG("The connected database has been detached out from under this connection. Issue "
				                       "DISCONNECT to clear the connection before running further SQL.")),
				    statement->query);
			}
			// Dispatch via the catalog — Supports(CONNECT) was validated at CONNECT time, so RemoteExecute
			// is contracted to be implemented. Wrap the returned TableRef into a SelectStatement.
			auto remote_ref = live->GetCatalog().RemoteExecute(*this, statement->query);
			auto rewritten = WrapAsSelect(std::move(remote_ref));
			// the rewrite is invisible to the user - keep reporting the SQL they issued
			rewritten->query = std::move(statement->query);
			statement = std::move(rewritten);
			AttachedDatabase::InvokeCloseIfLastReference(live, *this);
			// statement is now SELECT * FROM <remote-ref>; fall through.
		}
	}
	// the statement is moved into SubmitStatementInternal - keep the source text for error reporting
	auto query = statement->query;
	std::unique_ptr<QueryResult> result;
	try {
		BeginQueryInternal(lock, *statement);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (Exception::InvalidatesDatabase(error.Type())) {
			// fatal exceptions invalidate the entire database
			auto &db_instance = DatabaseInstance::GetDatabase(*this);
			ValidChecker::Invalidate(db_instance, error.RawMessage());
		}
		return ErrorResult<QueryResult>(std::move(error), query);
	}

	bool invalidate_query = true;
	try {
		result = SubmitStatementInternal(lock, std::move(statement), parameters);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (!ErrorInvalidatesTransaction(error.Code())) {
			// standard exceptions do not invalidate the current transaction
			invalidate_query = false;
		} else if (Exception::InvalidatesDatabase(error.Type())) {
			// fatal exceptions invalidate the entire database
			auto &db_instance = DatabaseInstance::GetDatabase(*this);
			ValidChecker::Invalidate(db_instance, error.RawMessage());
		}
		// other types of exceptions do invalidate the current transaction
		result = ErrorResult<QueryResult>(std::move(error), query);
	}
	if (result->HasError()) {
		// query failed: abort now, unless a delegated collector's execution already ended it
		if (active_query) {
			EndQueryInternal(lock, false, invalidate_query, result->GetErrorObject());
		}
		return result;
	}
	// A collector that builds its own result object finishes the query inside the submission, so
	// the query it belonged to may already be gone
	D_ASSERT(!active_query || active_query->IsOpenResult(*result));
	return result;
}

void ClientContext::LogQueryInternal(ClientContextLock &, std::string_view query) {
	if (!client_data->log_query_writer) {
#ifdef DUCKDB_FORCE_QUERY_LOG
		try {
			std::string log_path(DUCKDB_FORCE_QUERY_LOG);
			client_data->log_query_writer = std::make_unique<BufferedFileWriter>(FileSystem::GetFileSystem(*db), log_path,
			                                                              BufferedFileWriter::DEFAULT_OPEN_FLAGS);
		} catch (...) {
			return;
		}
#else
		return;
#endif
	}
	// log query path is set: log the query
	client_data->log_query_writer->WriteData(const_data_ptr_cast(query.data()), query.size());
	client_data->log_query_writer->WriteData(const_data_ptr_cast("\n"), 1);
	client_data->log_query_writer->Flush();
	client_data->log_query_writer->Sync();
}

std::unique_ptr<QueryResult> ClientContext::Query(std::unique_ptr<SQLStatement> statement, QueryParameters parameters) {
	auto lock = LockContext();
	parameters.result_eagerness = ResultEagerness::FORCED;
	try {
		InitialCleanup(*lock);
	} catch (std::exception &ex) {
		return ErrorResult<QueryResult>(ErrorData(ex), statement->query);
	}
	auto result = SubmitInternal(*lock, std::move(statement), parameters, true);
	if (result->HasError()) {
		if (transaction.HasActiveTransaction() && transaction.GetAutoRollback()) {
			transaction.Rollback(result->GetErrorObject());
		}
		return result;
	}
	return CompleteInternal(*lock, std::move(result));
}

std::unique_ptr<QueryResult> ClientContext::Query(std::string_view query, QueryParameters query_parameters) {
	auto lock = LockContext();
	// The lazy path bypasses ParseStatementsInternal → InitialCleanup, so clear leftover query state
	// (interrupt flag, etc.) ourselves.
	InitialCleanup(*lock);
	auto &profiler = QueryProfiler::Get(*this);
	profiler.StartQuery(query);
	// ParseIterator's constructor runs UTF-8 validation / Unicode-space strip and can throw — route
	// through ErrorResult so the source location attaches the same way Peek failures do.
	optional_ptr<StatementIterator> iterator_ptr;
	std::unique_ptr<StatementIterator> iterator_storage;
	try {
		iterator_storage = std::make_unique<StatementIterator>(ParseIterator(*this, query));
		iterator_ptr = *iterator_storage;
	} catch (const std::exception &ex) {
		return ErrorResult<QueryResult>(ErrorData(ex), query);
	}
	auto &iterator = *iterator_ptr;

	auto peek_or_error = [&](bool &has_now) -> std::unique_ptr<QueryResult> {
		try {
			has_now = iterator.Peek();
			return nullptr;
		} catch (const std::exception &ex) {
			return ErrorResult<QueryResult>(ErrorData(ex), query);
		}
	};

	bool has_current = false;
	if (auto error = peek_or_error(has_current)) {
		return error;
	}
	if (!has_current) {
		// no statements, return empty successful result
		StatementProperties properties;
		std::vector<Identifier> names;
		auto collection = std::make_unique<ColumnDataCollection>(Allocator::DefaultAllocator());
		return std::make_unique<QueryResult>(StatementType::INVALID_STATEMENT, properties, std::move(names),
		                              std::move(collection), GetClientProperties());
	}

	std::unique_ptr<QueryResult> result;
	optional_ptr<QueryResult> last_result;
	bool last_had_result = false;
	while (has_current) {
		// Get + preprocess the next engine-facing statement, reusing the lock we already hold. PRAGMA
		// reparse / MULTI_STATEMENT unpacking happen inside GetStatementForExecutionWithLock, which sees the
		// transaction state left by the previously executed statement. A peel can preprocess to
		// nothing, in which case statement is null and there is nothing to execute.
		std::unique_ptr<SQLStatement> statement;
		try {
			statement = iterator.GetStatementForExecutionWithLock(*lock);
		} catch (const std::exception &ex) {
			return ErrorResult<QueryResult>(ErrorData(ex), query);
		}

		// Look ahead WITHOUT parsing: HasMore() only walks the token cursor, so it never parses (and
		// never throws) the next statement here. The next statement is parsed later, in this loop's
		// next GetStatementForExecutionWithLock — after the current statement has executed.
		bool has_next = iterator.HasMore();

		if (has_next && query_parameters.statement_args && !query_parameters.statement_args->empty()) {
			return ErrorResult<QueryResult>(
			    ERROR_DATA(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Cannot prepare multiple statements at once!")),
			    query);
		}
		if (statement) {
			auto parameters = query_parameters;
			// Every statement of an eager query completes before the call returns, so none of them
			// leaves a producer parked for the consumer's choice
			parameters.result_eagerness = ResultEagerness::FORCED;
			auto current_result = SubmitInternal(*lock, std::move(statement), parameters);
			auto has_result = current_result->GetStatementProperties().return_type == StatementReturnType::QUERY_RESULT;
			if (!current_result->HasError()) {
				current_result = CompleteInternal(*lock, std::move(current_result));
			}
			if (current_result->HasError()) {
				if (transaction.HasActiveTransaction() && transaction.GetAutoRollback()) {
					transaction.Rollback(current_result->GetErrorObject());
				}
				// Reset the interrupted flag, this was set by the task that found the error
				// Next statements should not be bothered by that interruption
				interrupt_state = ClientInterruptState::NOT_INTERRUPTED;
				return current_result;
			}
			// now append the result to the list of results
			if (!last_result || !last_had_result) {
				// first result of the query
				result = std::move(current_result);
				last_result = result.get();
				last_had_result = has_result;
			} else if (has_result) {
				// later results; attach to the result chain, but only if there is a result
				last_result->next = std::move(current_result);
				last_result = last_result->next.get();
			}
			D_ASSERT(last_result);
		}

		has_current = has_next;
	}
	return result;
}

std::unique_ptr<QueryResult> ClientContext::Query(std::unique_ptr<SQLStatement> statement, std::shared_ptr<ResultFormat> format) {
	return Query(std::move(statement), QueryParameters(std::move(format)));
}

std::unique_ptr<QueryResult> ClientContext::Submit(std::string_view query, const QueryParameters &parameters) {
	auto lock = LockContext();
	try {
		InitialCleanup(*lock);

		auto statements = ParseStatementsInternal(*lock, query);
		if (statements.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("No statement to prepare!"));
		}
		if (statements.size() > 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Cannot prepare multiple statements at once!"));
		}

		return SubmitInternal(*lock, std::move(statements[0]), parameters, true);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		ProcessError(error, query);
		return std::make_unique<QueryResult>(std::move(error));
	}
}

std::unique_ptr<QueryResult> ClientContext::Submit(std::unique_ptr<SQLStatement> statement, const QueryParameters &parameters) {
	auto lock = LockContext();
	try {
		InitialCleanup(*lock);

		return SubmitInternal(*lock, std::move(statement), parameters, true);
	} catch (std::exception &ex) {
		return std::make_unique<QueryResult>(ErrorData(ex));
	}
}

std::unique_ptr<QueryResult> ClientContext::RunInternalStatement(std::unique_ptr<SQLStatement> statement,
                                                            const QueryParameters &parameters) {
	auto lock = LockContext();
	try {
		InitialCleanup(*lock);
	} catch (std::exception &ex) {
		return ErrorResult<QueryResult>(ErrorData(ex), statement->query);
	}
	QueryParameters params = parameters;
	params.result_eagerness = ResultEagerness::FORCED;
	return RunStatementInternal(*lock, std::move(statement), params, false);
}

std::unique_ptr<QueryResult> ClientContext::SubmitInternalStatement(std::unique_ptr<SQLStatement> statement,
                                                               const QueryParameters &parameters) {
	auto lock = LockContext();
	try {
		InitialCleanup(*lock);
	} catch (std::exception &ex) {
		return ErrorResult<QueryResult>(ErrorData(ex), statement->query);
	}
	return SubmitInternal(*lock, std::move(statement), parameters, false);
}

std::unique_ptr<QueryResult> ClientContext::SubmitInternal(ClientContextLock &lock, std::unique_ptr<SQLStatement> statement,
                                                      const QueryParameters &parameters, bool verify) {
	if (verify) {
		try {
			StatementVerification(lock, statement, parameters);
		} catch (std::exception &ex) {
			// preserve extra error data (like query location)
			return ErrorResult<QueryResult>(ErrorData(ex), statement->query);
		}
	}
	return SubmitStatement(lock, std::move(statement), parameters);
}

void ClientContext::WarnUser(const std::string &message, int sqlstate) {
	if (!EmitNotice(irs::pg::NoticeLevel::Warning, SQL_ERROR_DATA(ERR_CODE(sqlstate), ERR_MSG(message)))) {
		DUCKDB_LOG_WARNING(*this, message);
	}
}

void ClientContext::NoticeUser(int sqlstate, const std::string &message) {
	if (!EmitNotice(irs::pg::NoticeLevel::Notice, SQL_ERROR_DATA(ERR_CODE(sqlstate), ERR_MSG(message)))) {
		DUCKDB_LOG_INFO(*this, message);
	}
}

ABSL_CONST_INIT static absl::Mutex await_mutex(absl::kConstInit);

static absl::Duration TimeLeft(const optional_idx &deadline) {
	if (!deadline.IsValid()) {
		return absl::InfiniteDuration();
	}
	auto left = static_cast<int64_t>(deadline.GetIndex()) - TimePoint::Now();
	return absl::Nanoseconds(TimePoint::ToNanos(left));
}

const RoleAccess &Role(ClientContext &context, optional_idx bound) {
	if (!bound.IsValid()) {
		return context.security.CurrentRole();
	}
	static const RoleAccess NOBODY;
	auto access = context.security.snapshot ? context.security.snapshot->Access(bound.GetIndex()) : nullptr;
	return access ? *access : NOBODY;
}

bool ClientContext::FileSecretsVisible() const {
	if (access_scope) {
		return SecretsVisible();
	}
	auto properties = ActiveStatementProperties();
	return !properties || !properties->hide_secrets;
}

void ClientContext::CheckFileAccess(const std::string &requested, RoleCapability sufficient) {
	if (requested == "/dev/stdin" || requested == "/dev/stdout") {
		return;
	}
	const auto holds = [&](const RoleAccess &role) {
		return role.is_superuser || role.Uses(sufficient);
	};
	if (!access_scope && holds(security.CurrentRole())) {
		return;
	}
	const auto path = DBConfig::GetConfig(*this).SanitizeAllowedPath(requested);
	const auto covers = [&](const std::string &granted) {
		if (granted == path) {
			return true;
		}
		if (!granted.empty() && absl::StartsWith(path, granted) &&
		    (absl::EndsWith(granted, "/") || path[granted.size()] == '/')) {
			return true;
		}
		return FileSystem::HasGlob(granted) && Glob(path.c_str(), path.size(), granted.c_str(), granted.size());
	};
	const auto granted = [&](const FileGrant &grant) {
		return (grant.capability & sufficient) != RoleCapability::None && covers(grant.path);
	};
	const auto stored = [&](const StatementProperties &properties) {
		return absl::c_any_of(properties.storage_locations, covers);
	};
	bool allowed;
	if (access_scope) {
		auto properties = access_scope->properties.get_mutable();
		auto &role = access_scope->role ? *access_scope->role : security.CurrentRole();
		allowed = access_scope->catalog || absl::c_any_of(access_scope->storage_locations, covers);
		if (!allowed && holds(role)) {
			allowed = true;
			if (properties) {
				absl::MutexLock guard(access_scope->recording);
				if (!role.is_superuser && !properties->hide_secrets) {
					properties->hide_secrets = true;
				}
				if (&role != &security.CurrentRole() && absl::c_none_of(properties->file_grants, granted)) {
					properties->file_grants.push_back(FileGrant {path, sufficient});
				}
			}
		}
	} else {
		auto properties = ActiveStatementProperties();
		allowed = properties && (stored(*properties) || absl::c_any_of(properties->file_grants, granted));
	}
	if (!allowed) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("permission denied to access \"", requested, "\""),
		    ERR_DETAIL(sufficient == RoleCapability::WriteServerFiles
		                   ? "Only roles with privileges of the \"pg_write_server_files\" role may write to server "
		                     "files and URLs."
		                   : "Only roles with privileges of the \"pg_read_server_files\" role may read server files "
		                     "and URLs."));
	}
}

void ClientContext::InterruptFromSignal() {
	ClientInterruptState expected = ClientInterruptState::NOT_INTERRUPTED;
	interrupt_state.compare_exchange_strong(expected, ClientInterruptState::INTERRUPTED);
}

void ClientContext::Interrupt() {
	ClientInterruptState expected = ClientInterruptState::NOT_INTERRUPTED;
	if (interrupt_state.compare_exchange_strong(expected, ClientInterruptState::INTERRUPTED)) {
		Notify();
	}
}

absl::Mutex &ClientContext::AwaitMutex() {
	return await_mutex;
}

void ClientContext::Notify() {
	absl::MutexLock wake(await_mutex);
}

void ClientContext::Block(const absl::Condition &ready) {
	while (!await_mutex.AwaitWithTimeout(ready, TimeLeft(query_deadline)) || IsInterrupted()) {
		InterruptCheck();
	}
}

bool ClientContext::IsInterrupted() const {
	return interrupt_state.load(std::memory_order_relaxed) == ClientInterruptState::INTERRUPTED;
}

void ClientContext::ClearInterrupt() {
	interrupt_state = ClientInterruptState::NOT_INTERRUPTED;
}

void ClientContext::SuppressInterrupts() {
	interrupt_state = ClientInterruptState::INTERRUPTS_SUPPRESSED;
}

static bool DeadlinePassed(const optional_idx &deadline) {
	return deadline.IsValid() && static_cast<idx_t>(TimePoint::Now()) >= deadline.GetIndex();
}

void ClientContext::InterruptCheck() const {
	if (IsInterrupted()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED), ERR_MSG("canceling statement due to user request"));
	}
	if (DeadlinePassed(query_deadline)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED), ERR_MSG("canceling statement due to statement timeout"));
	}
}

bool ClientContext::InterruptPending() const {
	return IsInterrupted() || DeadlinePassed(query_deadline);
}

void ClientContext::RunTransactionStatementInternal(const TransactionInfo &info) {
	auto type = info.type;
	if (type == TransactionType::COMMIT && transaction.HasActiveTransaction() &&
	    ValidChecker::IsInvalidated(ActiveTransaction())) {
		// transaction is invalidated - turn COMMIT into ROLLBACK
		type = TransactionType::ROLLBACK;
	}
	switch (type) {
	case TransactionType::BEGIN_TRANSACTION: {
		if (!transaction.IsAutoCommit()) {
			if (EmitNotice(irs::pg::NoticeLevel::Warning,
			               SQL_ERROR_DATA(ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
			                              ERR_MSG("there is already a transaction in progress")))) {
				break;
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
			                ERR_MSG("cannot start a transaction within a transaction"));
		}
		// Resolve effective isolation level and read-only mode from defaults,
		// then override with explicit BEGIN options if specified.
		auto isolation = info.isolation_level != TransactionIsolationLevel::TRANSACTION_DEFAULT_ISOLATION
		                     ? info.isolation_level
		                     : Settings::Get<DefaultTransactionIsolationSetting>(*this);
		bool read_only = Settings::Get<DefaultTransactionReadOnlySetting>(*this);
		if (info.modifier == TransactionModifierType::TRANSACTION_READ_ONLY) {
			read_only = true;
		} else if (info.modifier == TransactionModifierType::TRANSACTION_READ_WRITE) {
			read_only = false;
		}
		// Set isolation level before starting the transaction
		transaction.SetIsolationLevel(isolation);
		transaction.SetAutoCommit(false);
		if (read_only) {
			transaction.SetReadOnly();
		}
		transaction.SetInvalidationPolicy(info.invalidation_policy);
		transaction.SetAutoRollback(info.auto_rollback);
		if (Settings::Get<ImmediateTransactionModeSetting>(*this)) {
			auto databases = DatabaseManager::Get(*this).GetDatabases(*this);
			for (auto &attached : databases) {
				if (ValidChecker::IsInvalidated(*attached)) {
					continue;
				}
				transaction.ActiveTransaction().GetTransaction(*attached);
			}
		}
		break;
	}
	case TransactionType::COMMIT:
		if (transaction.IsAutoCommit()) {
			if (EmitNotice(irs::pg::NoticeLevel::Warning,
			               SQL_ERROR_DATA(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION),
			                              ERR_MSG("there is no transaction in progress")))) {
				break;
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION),
			                ERR_MSG("cannot commit - no transaction is active"));
		}
		transaction.Commit();
		// The commit is irreversible, so ignore interrupts until the next query.
		SuppressInterrupts();
		break;
	case TransactionType::ROLLBACK: {
		if (transaction.IsAutoCommit()) {
			if (EmitNotice(irs::pg::NoticeLevel::Warning,
			               SQL_ERROR_DATA(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION),
			                              ERR_MSG("there is no transaction in progress")))) {
				break;
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION),
			                ERR_MSG("cannot rollback - no transaction is active"));
		}
		auto &valid_checker = ValidChecker::Get(transaction.ActiveTransaction());
		if (valid_checker.IsInvalidated()) {
			ErrorData error(SQL_ERROR_DATA(ERR_CODE(ERRCODE_IN_FAILED_SQL_TRANSACTION),
			                               ERR_MSG(valid_checker.InvalidatedMessage())));
			transaction.Rollback(error);
		} else {
			transaction.Rollback(nullptr);
		}
		break;
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unrecognized transaction type!"));
	}
}

void ClientContext::RunTransactionStatement(const TransactionInfo &info) {
	auto lock = LockContext();
	InitialCleanup(*lock);
	if (is_connected) {
		auto statement = std::make_unique<TransactionStatement>(info.Copy());
		statement->query = info.ToString();
		QueryParameters parameters;
		parameters.result_eagerness = ResultEagerness::FORCED;
		auto result = RunStatementInternal(*lock, std::move(statement), parameters);
		if (result->HasError()) {
			if (transaction.HasActiveTransaction() && transaction.GetAutoRollback()) {
				transaction.Rollback(result->GetErrorObject());
			}
			ClearInterrupt();
			result->ThrowError();
		}
		return;
	}
	auto &db_instance = DatabaseInstance::GetDatabase(*this);
	if (ValidChecker::IsInvalidated(db_instance)) {
		throw ErrorManager::InvalidatedDatabase(*this, ValidChecker::InvalidatedMessage(db_instance));
	}
	RunTransactionStatementInternal(info);
}

void ClientContext::RunFunctionInTransactionInternal(ClientContextLock &lock, const std::function<void(void)> &fun,
                                                     bool requires_valid_transaction) {
	if (requires_valid_transaction && transaction.HasActiveTransaction() &&
	    ValidChecker::IsInvalidated(ActiveTransaction())) {
		THROW_SQL_ERROR_FROM_DATA(ErrorManager::InvalidatedTransaction(*this));
	}

	// check if we are on AutoCommit. In this case we should start a transaction
	bool require_new_transaction = transaction.IsAutoCommit() && !transaction.HasActiveTransaction();
	if (require_new_transaction) {
		D_ASSERT(!active_query);
		transaction.BeginTransaction();
		interrupt_state = ClientInterruptState::NOT_INTERRUPTED;
	}
	try {
		fun();
	} catch (std::exception &ex) {
		ErrorData error(ex);
		bool invalidates_transaction = true;
		if (!ErrorInvalidatesTransaction(error.Code())) {
			// standard exceptions don't invalidate the transaction
			invalidates_transaction = false;
		} else if (Exception::InvalidatesDatabase(error.Type())) {
			auto &db_instance = DatabaseInstance::GetDatabase(*this);
			ValidChecker::Invalidate(db_instance, error.RawMessage());
		}
		if (require_new_transaction) {
			transaction.Rollback(error);
		} else if (invalidates_transaction) {
			ValidChecker::Invalidate(ActiveTransaction(), error.RawMessage());
		}
		throw;
	}
	if (require_new_transaction) {
		transaction.Commit();
	}
}

void ClientContext::RunFunctionInTransaction(const std::function<void(void)> &fun, bool requires_valid_transaction) {
	auto lock = LockContext();
	RunFunctionInTransactionInternal(*lock, fun, requires_valid_transaction);
}

std::unique_ptr<TableDescription> ClientContext::TableInfo(const Identifier &database_name, const Identifier &schema_name,
                                                      const Identifier &table_name) {
	std::unique_ptr<TableDescription> result;
	RunFunctionInTransaction([&]() {
		// Obtain the table from the catalog.
		auto table = Catalog::GetEntry<TableCatalogEntry>(*this, QualifiedName(database_name, schema_name, table_name),
		                                                  OnEntryNotFound::RETURN_NULL);
		if (!table) {
			return;
		}
		// Describe the table at its resolved location, not the input identifiers.
		auto &catalog = table->ParentCatalog();
		result = std::make_unique<TableDescription>(QualifiedName(catalog.GetName(), table->ParentSchemaName(), table->name));
		result->readonly = catalog.GetAttached().IsReadOnly();
		for (auto &column : table->GetColumns().Logical()) {
			result->columns.emplace_back(column.Copy());
		}
	});
	return result;
}

SettingLookupResult ClientContext::TryGetCurrentSetting(NoCheckTag, const Identifier &key, Value &result) const {
	optional_ptr<const ConfigurationOption> option;
	// try to get the setting index
	auto &db_config = DBConfig::GetConfig(*this);
	auto setting_index = db_config.TryGetSettingIndex(key, option);
	if (setting_index.IsValid()) {
		// generic setting - try to fetch it
		auto lookup_result =
		    config.user_settings.TryGetSetting(db_config.user_settings, setting_index.GetIndex(), result);
		if (lookup_result) {
			return lookup_result;
		}
	}
	if (option && option->get_setting) {
		// legacy callback
		result = option->get_setting(*this);
		return SettingLookupResult(SettingScope::LOCAL);
	}
	if (!option) {
		auto entry = config.custom_settings.find(key.GetIdentifierName());
		if (entry != config.custom_settings.end()) {
			result = entry->second;
			return SettingLookupResult(SettingScope::LOCAL);
		}
	}
	// setting is not set - get the default value
	return DBConfig::TryGetDefaultValue(option, result);
}

SettingLookupResult ClientContext::TryGetFileSetting(const Identifier &key, Value &result) const {
	if (!FileSecretsVisible() && DBConfig::GetConfig(*this).credential_settings.count(key)) {
		return SettingLookupResult();
	}
	return TryGetCurrentSetting(NoCheck, key, result);
}

SettingLookupResult ClientContext::TryGetCurrentSetting(const RoleAccess &role, const Identifier &key, Value &result) {
	Settings::CheckRead(*this, key, role);
	return TryGetCurrentSetting(NoCheck, key, result);
}

SettingLookupResult ClientContext::TryGetCurrentUserSetting(idx_t setting_index, Value &result) const {
	auto &db_config = DBConfig::GetConfig(*this);
	return config.user_settings.TryGetSetting(db_config.user_settings, setting_index, result);
}

ParserOptions ClientContext::GetParserOptions() {
	ParserOptions options;
	options.identifier_case_mode = Settings::Get<PreserveIdentifierCaseSetting>(*this);
	options.integer_division = Settings::Get<IntegerDivisionSetting>(*this);
	options.grammar = CompiledGrammar::Get(*this);
	return options;
}

ClientProperties ClientContext::GetClientProperties() {
	std::string timezone = "UTC";
	TryGetCurrentSetting("TimeZone", timezone);
	ArrowOffsetSize arrow_offset_size = ArrowOffsetSize::REGULAR;
	if (Settings::Get<ArrowLargeBufferSizeSetting>(*this)) {
		arrow_offset_size = ArrowOffsetSize::LARGE;
	}
	bool arrow_use_list_view = Settings::Get<ArrowOutputListViewSetting>(*this);
	bool arrow_lossless_conversion = Settings::Get<ArrowLosslessConversionSetting>(*this);
	auto arrow_format_version = Settings::Get<ArrowOutputVersionSetting>(*this);
	return {timezone,
	        arrow_offset_size,
	        arrow_use_list_view,
	        arrow_lossless_conversion,
	        arrow_format_version,
	        this};
}

} // namespace duckdb
