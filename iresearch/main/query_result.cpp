#include "iresearch/main/query_result.hpp"

#include "iresearch/common/box_renderer.hpp"
#include "iresearch/common/column_data_collection_render_interface.hpp"
#include "iresearch/common/printer.hpp"
#include "iresearch/common/string_util.hpp"
#include <string>
#include "iresearch/common/types/column/column_data_collection.hpp"
#include <vector>
#include "iresearch/execution/executor.hpp"
#include "iresearch/main/buffered_data/buffered_data.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/prepared_statement_data.hpp"
#include "iresearch/main/retained_result_collection.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

BaseQueryResult::BaseQueryResult(StatementType statement_type, StatementProperties properties_p,
                                 std::vector<LogicalType> types_p, std::vector<Identifier> names_p)
    : statement_type(statement_type), properties(std::move(properties_p)), types(std::move(types_p)),
      names(std::move(names_p)), success(true) {
	D_ASSERT(types.size() == names.size());
}

BaseQueryResult::BaseQueryResult(ErrorData error) : success(false), error(std::move(error)) {
	// Assert that the error object is initialized
	D_ASSERT(this->error.HasError());
}

BaseQueryResult::~BaseQueryResult() {
}

void BaseQueryResult::ThrowError(const std::string &prepended_message) const {
	D_ASSERT(HasError());
	error.Throw(prepended_message);
}

void BaseQueryResult::ThrowIfError(const std::string &prepended_message) const {
	if (HasError()) {
		error.Throw(prepended_message);
	}
}

void BaseQueryResult::SetError(ErrorData error) {
	success = !error.HasError();
	this->error = std::move(error);
}

bool BaseQueryResult::HasError() const {
	D_ASSERT(error.HasError() == !success);
	return !success;
}

const ExceptionType &BaseQueryResult::GetErrorType() const {
	return error.Type();
}

const std::string &BaseQueryResult::GetError() const {
	D_ASSERT(HasError());
	return error.Message();
}

ErrorData &BaseQueryResult::GetErrorObject() {
	return error;
}

idx_t BaseQueryResult::ColumnCount() const {
	return types.size();
}

StatementType BaseQueryResult::GetStatementType() const {
	return statement_type;
}

const StatementProperties &BaseQueryResult::GetStatementProperties() const {
	return properties;
}

const std::vector<LogicalType> &BaseQueryResult::GetTypes() const {
	return types;
}

const std::vector<Identifier> &BaseQueryResult::GetNames() const {
	return names;
}

//===--------------------------------------------------------------------===//
// Construction
//===--------------------------------------------------------------------===//
QueryResult::QueryResult(std::shared_ptr<ClientContext> context_p, PreparedStatementData &statement,
                         std::vector<LogicalType> types_p, ClientProperties client_properties_p,
                         std::shared_ptr<BufferedData> buffer_p)
    : BaseQueryResult(statement.statement_type, statement.properties, std::move(types_p), statement.names),
      client_properties(std::move(client_properties_p)), context(std::move(context_p)), buffer(std::move(buffer_p)) {
	if (buffer) {
		format = buffer->SharedFormat();
		format_state = buffer->SharedFormatState();
	} else {
		format = ChunkFormat::InMemory();
		InitializeChunkFormatState();
	}
}

QueryResult::QueryResult(StatementType statement_type, StatementProperties properties, std::vector<Identifier> names_p,
                         std::unique_ptr<ColumnDataCollection> collection_p, ClientProperties client_properties_p)
    : BaseQueryResult(statement_type, std::move(properties), collection_p->Types(), std::move(names_p)),
      client_properties(std::move(client_properties_p)), format(ChunkFormat::InMemory()),
      collection(std::make_unique<ChunkRetainedCollection>(std::move(collection_p))) {
	InitializeChunkFormatState();
}

QueryResult::QueryResult(StatementType statement_type, StatementProperties properties, std::vector<LogicalType> types_p,
                         std::vector<Identifier> names_p, std::unique_ptr<RetainedResultCollection> collection_p,
                         std::shared_ptr<ResultFormat> format_p, std::shared_ptr<ResultFormatGlobalState> format_state_p,
                         ClientProperties client_properties_p)
    : BaseQueryResult(statement_type, std::move(properties), std::move(types_p), std::move(names_p)),
      client_properties(std::move(client_properties_p)), format(std::move(format_p)),
      format_state(std::move(format_state_p)), collection(std::move(collection_p)) {
	D_ASSERT(format && format_state && collection);
}

QueryResult::QueryResult(ErrorData error)
    : BaseQueryResult(std::move(error)),
      client_properties("UTC", ArrowOffsetSize::REGULAR, false, false, ArrowFormatVersion::V1_0, nullptr),
      format(ChunkFormat::InMemory()) {
	InitializeChunkFormatState();
}

QueryResult::~QueryResult() {
	Close();
}

void QueryResult::DeduplicateColumns(std::vector<std::string> &names, const std::string &separator) {
	DeduplicateNames(
	    names.size(), [&](idx_t i) -> const std::string & { return names[i]; },
	    [&](idx_t i, std::string &&name) { names[i] = std::move(name); }, [](idx_t) { return true; }, separator);
}

void QueryResult::DeduplicateColumns(std::vector<Identifier> &names,
                                     const std::function<bool(const Identifier &)> &can_rename,
                                     const std::string &separator) {
	DeduplicateNames(
	    names.size(), [&](idx_t i) -> const std::string & { return names[i].GetIdentifierName(); },
	    [&](idx_t i, std::string &&name) { names[i] = Identifier(std::move(name)); },
	    [&](idx_t i) { return !can_rename || can_rename(names[i]); }, separator);
}

const Identifier &QueryResult::ColumnName(idx_t index) const {
	auto &names = GetNames();
	D_ASSERT(index < names.size());
	return names[index];
}

//===--------------------------------------------------------------------===//
// Execution
//===--------------------------------------------------------------------===//
std::unique_ptr<ClientContextLock> QueryResult::LockContext() {
	if (!context) {
		const bool has_error = HasError();
		throw InvalidInputException(absl::StrCat("Attempting to execute an unsuccessful or closed query result",
		                                         has_error ? "\nError: " : "",
		                                         has_error ? GetError() : std::string_view {}));
	}
	return context->LockContext();
}

bool QueryResult::IsOpenInternal(ClientContextLock &lock) {
	if (HasError() || !context) {
		return false;
	}
	return context->IsActiveResult(lock, *this);
}

void QueryResult::CheckExecutableInternal(ClientContextLock &lock) {
	if (!IsOpenInternal(lock)) {
		const bool has_error = HasError();
		throw InvalidInputException(absl::StrCat("Attempting to execute an unsuccessful or closed query result",
		                                         has_error ? "\nError: " : "",
		                                         has_error ? GetError() : std::string_view {}));
	}
}

QueryResultState QueryResult::Cancelled() {
	if (!HasError()) {
		SetError(ErrorData(ExceptionType::INTERRUPT,
		                   "The execution of the query was cancelled before it could finish, likely caused by "
		                   "executing a different query"));
	}
	return QueryResultState::EXECUTION_ERROR;
}

QueryResultState QueryResult::ExecuteTask(std::function<void()> on_reschedule_arg) {
	auto lock = LockContext();
	CheckExecutableInternal(*lock);
	return context->ExecuteTaskInternal(*lock, *this, std::move(on_reschedule_arg));
}

void QueryResult::OnFinished(std::function<void()> on_finished) {
	if (context) {
		auto lock = LockContext();
		if (IsOpenInternal(*lock)) {
			on_finished = context->GetExecutor().SetOnFinished(std::move(on_finished));
		}
	}
	if (on_finished) {
		on_finished();
	}
}

void QueryResult::Close() {
	if (buffer) {
		buffer->Close();
	}
	if (context) {
		auto lock = context->LockContext();
		if (context->IsActiveResult(*lock, *this)) {
			// Abandoned before the result was consumed: release the active-query state now (matching
			// InitialCleanup) instead of leaking it until the next query or context teardown
			context->CleanupInternal(*lock, this, false);
		}
	}
	context.reset();
}

std::unique_ptr<QueryResult> QueryResult::TakeCollectorResult() {
	if (buffer || HasError() || !context) {
		return nullptr;
	}
	auto owner = context;
	auto lock = owner->LockContext();
	if (!IsOpenInternal(*lock)) {
		Cancelled();
		context.reset();
		return nullptr;
	}
	auto produced = owner->CompleteDelegatedInternal(*lock, *this);
	context.reset();
	return produced;
}

std::unique_ptr<QueryResult> QueryResult::Finish(std::unique_ptr<QueryResult> pending) {
	if (auto produced = pending->TakeCollectorResult()) {
		return produced;
	}
	pending->Complete();
	return pending;
}

//===--------------------------------------------------------------------===//
// Format
//===--------------------------------------------------------------------===//
void QueryResult::InitializeChunkFormatState() {
	ResultFormatContext format_context {GetTypes(), GetNames(), client_properties, ResultOrdering::UNORDERED};
	format_state = format->InitGlobal(format_context);
}

const ResultFormat &QueryResult::Format() const {
	D_ASSERT(format);
	return *format;
}

void QueryResult::AdoptCollected(QueryResult &produced) {
	collection = std::move(produced.collection);
}

void QueryResult::ThrowFormatMismatch(const char *expected) const {
	throw InvalidInputException("This query result is in the \"%s\" format, but it was asked for the \"%s\" format",
	                            Format().Name(), expected);
}

void QueryResult::PrepareCollected(const char *expected) {
	Complete();
	if (HasError()) {
		throw InvalidInputException("Attempting to get collection from an unsuccessful query result\n: Error %s",
		                            GetError());
	}
	if (!StringUtil::Equals(Format().Name(), expected)) {
		ThrowFormatMismatch(expected);
	}
	if (!IsCollected()) {
		ThrowNoCollection();
	}
}

//===--------------------------------------------------------------------===//
// Retention
//===--------------------------------------------------------------------===//

void QueryResult::Complete() {
	if (IsCollected() || HasError() || !context) {
		return;
	}
	// The handle may hold the last reference to the context, which the lock below outlives
	auto keep_alive = context;
	auto lock = keep_alive->LockContext();
	CompleteInternal(*lock);
}

void QueryResult::CompleteInternal(ClientContextLock &lock) {
	if (IsCollected() || HasError() || !context) {
		return;
	}
	if (!IsOpenInternal(lock)) {
		Cancelled();
		context.reset();
		return;
	}
	D_ASSERT(buffer);
	buffer->Decide(ResultLifetime::RETAINED);
	QueryResultState state;
	while (!IsTerminal(state = context->ExecuteTaskInternal(lock, *this))) {
		if (state == QueryResultState::BLOCKED || state == QueryResultState::READY ||
		    state == QueryResultState::NO_TASKS_AVAILABLE) {
			context->WaitForTask(lock, *this);
		}
	}
	if (state == QueryResultState::FINISHED) {
		auto produced = context->GetExecutor().GetResult();
		// Cleanup can fail on an autocommit commit; it records the error on this result
		context->CleanupInternal(lock, this, false);
		if (!HasError()) {
			AdoptCollected(*produced);
		}
	}
	context.reset();
}

void QueryResult::ThrowNoCollection() const {
	throw InvalidInputException("This query result no longer holds a collection: it was taken with TakeCollection, or "
	                            "the result was closed before it was collected");
}

idx_t QueryResult::RowCount() {
	Complete();
	if (HasError()) {
		return 0;
	}
	if (!IsCollected()) {
		ThrowNoCollection();
	}
	return collection->Count();
}

//===--------------------------------------------------------------------===//
// Fetch
//===--------------------------------------------------------------------===//
void QueryResult::EndQuery(ClientContextLock &lock, bool invalidate_transaction) {
	context->CleanupInternal(lock, this, invalidate_transaction);
}

void QueryResult::HandleFetchFailure(ClientContextLock &lock, ErrorData error) {
	bool invalidate_query = true;
	if (!context->ErrorInvalidatesTransaction(error.Type())) {
		// standard exceptions do not invalidate the current transaction
		invalidate_query = false;
	} else if (Exception::InvalidatesDatabase(error.Type())) {
		// fatal exceptions invalidate the entire database
		auto &db_instance = DatabaseInstance::GetDatabase(*context);
		ValidChecker::Invalidate(db_instance, error.RawMessage());
	}
	context->ProcessError(error, context->GetCurrentQuery());
	SetError(std::move(error));
	context->CleanupInternal(lock, this, invalidate_query);
}

std::unique_ptr<DataChunk> QueryResult::FetchRaw() {
	Complete();
	if (HasError()) {
		throw InvalidInputException("Attempting to fetch from an unsuccessful query result\nError: %s", GetError());
	}
	if (!Format().Is<ChunkFormat>()) {
		ThrowFormatMismatch(ChunkFormat::NAME);
	}
	if (!collection) {
		ThrowNoCollection();
	}
	return collection->Cast<ChunkRetainedCollection>().FetchRaw();
}

//===--------------------------------------------------------------------===//
// Rendering
//===--------------------------------------------------------------------===//

} // namespace duckdb
