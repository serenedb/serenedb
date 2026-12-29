////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/session/result/query_result.hpp"

#include <string>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/result/box_renderer.hpp"
#include "server/session/result/buffered_data.hpp"
#include "server/session/result/column_data_collection_render_interface.hpp"
#include "server/session/result/retained_result_collection.hpp"

namespace duckdb {

BaseQueryResult::BaseQueryResult(StatementType statement_type,
                                 StatementProperties properties_p,
                                 std::vector<LogicalType> types_p,
                                 std::vector<Identifier> names_p)
  : statement_type(statement_type),
    properties(std::move(properties_p)),
    types(std::move(types_p)),
    names(std::move(names_p)) {
  D_ASSERT(types.size() == names.size());
}

BaseQueryResult::BaseQueryResult(irs::pg::SqlErrorData error,
                                 std::string_view failed_query) {
  SetError(std::move(error), failed_query);
  SDB_ASSERT(HasError());
}

BaseQueryResult::~BaseQueryResult() = default;

void BaseQueryResult::ThrowIfError(std::string_view prepended_message) const {
  if (HasError()) {
    auto thrown = error;
    thrown.errmsg.insert(0, prepended_message);
    irs::ThrowSqlError(std::move(thrown));
  }
}

void BaseQueryResult::SetError(irs::pg::SqlErrorData error,
                               std::string_view failed_query) {
  this->error = std::move(error);
  this->failed_query = this->error.cursorpos > 0 ? failed_query : "";
}

std::string BaseQueryResult::GetError() const {
  SDB_ASSERT(HasError());
  return irs::pg::FullMessage(error, failed_query);
}

idx_t BaseQueryResult::ColumnCount() const { return types.size(); }

StatementType BaseQueryResult::GetStatementType() const {
  return statement_type;
}

const StatementProperties& BaseQueryResult::GetStatementProperties() const {
  return properties;
}

const std::vector<LogicalType>& BaseQueryResult::GetTypes() const {
  return types;
}

const std::vector<Identifier>& BaseQueryResult::GetNames() const {
  return names;
}

//===--------------------------------------------------------------------===//
// Construction
//===--------------------------------------------------------------------===//
QueryResult::QueryResult(std::shared_ptr<sdb::ConnectionContext> context_p,
                         PreparedStatementData& statement,
                         std::vector<LogicalType> types_p,
                         std::shared_ptr<BufferedData> buffer_p)
  : BaseQueryResult(statement.statement_type, statement.properties,
                    std::move(types_p), statement.names),
    context(std::move(context_p)),
    buffer(std::move(buffer_p)) {
  if (buffer) {
    format = buffer->SharedFormat();
    format_state = buffer->SharedFormatState();
  } else {
    format = ChunkFormat::InMemory();
    format_state = std::make_unique<ChunkFormat::GlobalState>();
  }
}

QueryResult::QueryResult(StatementType statement_type,
                         StatementProperties properties,
                         std::vector<Identifier> names_p,
                         std::unique_ptr<ColumnDataCollection> collection_p)
  : BaseQueryResult(statement_type, std::move(properties),
                    collection_p->Types(), std::move(names_p)),
    format(ChunkFormat::InMemory()),
    format_state(std::make_unique<ChunkFormat::GlobalState>()),
    collection(
      std::make_unique<ChunkRetainedCollection>(std::move(collection_p))) {}

QueryResult::QueryResult(
  StatementType statement_type, StatementProperties properties,
  std::vector<LogicalType> types_p, std::vector<Identifier> names_p,
  std::unique_ptr<RetainedResultCollection> collection_p,
  std::shared_ptr<ResultFormat> format_p,
  std::shared_ptr<ResultFormatGlobalState> format_state_p)
  : BaseQueryResult(statement_type, std::move(properties), std::move(types_p),
                    std::move(names_p)),
    format(std::move(format_p)),
    format_state(std::move(format_state_p)),
    collection(std::move(collection_p)) {
  D_ASSERT(format && format_state && collection);
}

QueryResult::QueryResult(irs::pg::SqlErrorData error,
                         std::string_view failed_query)
  : BaseQueryResult(std::move(error), failed_query),
    format(ChunkFormat::InMemory()),
    format_state(std::make_unique<ChunkFormat::GlobalState>()) {}

QueryResult::~QueryResult() { Close(); }

bool QueryResult::DeduplicateColumns(std::span<std::string> names,
                                     const std::string& separator) {
  return DeduplicateNames(
    names.size(), [&](idx_t i) -> const std::string& { return names[i]; },
    [&](idx_t i, std::string&& name) { names[i] = std::move(name); },
    [](idx_t) { return true; }, separator);
}

bool QueryResult::DeduplicateColumns(
  std::span<Identifier> names,
  const std::function<bool(const Identifier&)>& can_rename,
  const std::string& separator) {
  return DeduplicateNames(
    names.size(),
    [&](idx_t i) -> const std::string& { return names[i].GetIdentifierName(); },
    [&](idx_t i, std::string&& name) {
      names[i] = Identifier(std::move(name));
    },
    [&](idx_t i) { return !can_rename || can_rename(names[i]); }, separator);
}

const Identifier& QueryResult::ColumnName(idx_t index) const {
  auto& names = GetNames();
  D_ASSERT(index < names.size());
  return names[index];
}

//===--------------------------------------------------------------------===//
// Execution
//===--------------------------------------------------------------------===//
sdb::ConnectionLock QueryResult::LockContext() {
  if (!context) {
    ThrowIfError(
      "Attempting to execute an unsuccessful or closed query result\nError: ");
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("Attempting to execute an unsuccessful or closed query result"));
  }
  return context->LockContext();
}

bool QueryResult::IsOpenInternal(sdb::ConnectionLock& lock) {
  if (HasError() || !context) {
    return false;
  }
  return context->IsActiveResult(lock, *this);
}

void QueryResult::CheckExecutableInternal(sdb::ConnectionLock& lock) {
  if (!IsOpenInternal(lock)) {
    ThrowIfError(
      "Attempting to execute an unsuccessful or closed query result\nError: ");
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("Attempting to execute an unsuccessful or closed query result"));
  }
}

QueryResultState QueryResult::Cancelled() {
  if (!HasError()) {
    SetError(SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_QUERY_CANCELED),
      ERR_MSG("The execution of the query was cancelled before it could "
              "finish, likely caused by executing a different query")));
  }
  return QueryResultState::EXECUTION_ERROR;
}

QueryResultState QueryResult::ExecuteTask(
  std::function<void()> on_reschedule_arg) {
  if (IsCollected()) {
    return QueryResultState::FINISHED;
  }
  auto lock = LockContext();
  CheckExecutableInternal(lock);
  return context->ExecuteTaskInternal(lock, *this,
                                      std::move(on_reschedule_arg));
}

void QueryResult::OnFinished(std::function<void()> on_finished) {
  if (context) {
    auto lock = LockContext();
    if (IsOpenInternal(lock)) {
      on_finished =
        context->GetExecutor().SetOnFinished(std::move(on_finished));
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
    if (context->IsActiveResult(lock, *this)) {
      context->CleanupInternal(lock, this);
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
  if (!IsOpenInternal(lock)) {
    Cancelled();
    context.reset();
    return nullptr;
  }
  auto produced = owner->CompleteDelegated(lock, *this);
  context.reset();
  return produced;
}

//===--------------------------------------------------------------------===//
// Format
//===--------------------------------------------------------------------===//
const ResultFormat& QueryResult::Format() const {
  D_ASSERT(format);
  return *format;
}

void QueryResult::AdoptCollected(QueryResult& produced) {
  collection = std::move(produced.collection);
}

void QueryResult::ThrowFormatMismatch(const char* expected) const {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("This query result is in the \"", Format().Name(),
            "\" format, but it was asked for the \"", expected, "\" format"));
}

void QueryResult::PrepareCollected(const char* expected) {
  Complete();
  ThrowIfError(
    "Attempting to get collection from an unsuccessful query result\n: Error ");
  if (std::string_view{Format().Name()} != expected) {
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
  // The handle may hold the last reference to the context, which the lock below
  // outlives
  auto keep_alive = context;
  auto lock = keep_alive->LockContext();
  CompleteInternal(lock);
}

void QueryResult::CompleteInternal(sdb::ConnectionLock& lock) {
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
    if (state == QueryResultState::BLOCKED ||
        state == QueryResultState::READY ||
        state == QueryResultState::NO_TASKS_AVAILABLE) {
      context->WaitForTask(lock, *this);
    }
  }
  if (state == QueryResultState::FINISHED) {
    auto produced = context->GetExecutor().GetResult();
    // Cleanup can fail on an autocommit commit; it records the error on this
    // result
    context->CleanupInternal(lock, this);
    if (!HasError()) {
      AdoptCollected(*produced);
    }
  }
  context.reset();
}

void QueryResult::ThrowNoCollection() const {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
    ERR_MSG(
      "This query result no longer holds a collection: it was taken with "
      "TakeCollection, or the result was closed before it was collected"));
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
void QueryResult::EndQuery(sdb::ConnectionLock& lock) {
  context->CleanupInternal(lock, this);
}

void QueryResult::HandleFetchFailure(sdb::ConnectionLock& lock,
                                     irs::pg::SqlErrorData error) {
  const auto query = context->GetCurrentQuery();
  context->ProcessError(error, query);
  SetError(std::move(error), query);
  context->CleanupInternal(lock, this);
}

std::unique_ptr<DataChunk> QueryResult::FetchRaw() {
  Complete();
  ThrowIfError(
    "Attempting to fetch from an unsuccessful query result\nError: ");
  if (!Format().Is<ChunkFormat>()) {
    ThrowFormatMismatch(ChunkFormat::NAME);
  }
  if (!collection) {
    ThrowNoCollection();
  }
  return downCast<ChunkRetainedCollection>(*collection).FetchRaw();
}

//===--------------------------------------------------------------------===//
// Rendering
//===--------------------------------------------------------------------===//

}  // namespace duckdb
