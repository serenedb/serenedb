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

#include "server/session/result/query_result_stream.hpp"

#include "server/session/connection_context.hpp"
#include "server/session/result/buffered_data.hpp"
#include "server/session/result/unit.hpp"

namespace duckdb {

ResultStreamBase::ResultStreamBase(std::unique_ptr<QueryResult> result,
                                   const char* expected_format)
  : handle(std::move(result)) {
  if (!handle) {
    throw InvalidInputException(
      "Attempting to open a stream on a query result that does not exist");
  }
  if (handle->HasError()) {
    throw InvalidInputException(
      "Attempting to open a stream on an unsuccessful query result\nError: %s",
      handle->GetError());
  }
  if (handle->GetStatementProperties().result_eagerness ==
      ResultEagerness::FORCED) {
    throw InvalidInputException(
      "Attempting to open a stream on a %s statement, which completes before "
      "its result is returned",
      StatementTypeToString(handle->GetStatementType()));
  }
  if (!handle->HasBufferedData()) {
    throw InvalidInputException(
      "Attempting to open a stream on a query result that has no streaming "
      "buffer");
  }
  if (handle->GetBufferedData().Decide(ResultLifetime::DRAINING) !=
      ResultLifetime::DRAINING) {
    throw InvalidInputException(
      "Attempting to open a stream on a query result that is being retained");
  }
  if (std::string_view{handle->Format().Name()} != expected_format) {
    throw InvalidInputException(
      "Attempting to open a \"%s\" stream on a query result in the \"%s\" "
      "format",
      expected_format, handle->Format().Name());
  }
}

ResultStreamBase::~ResultStreamBase() { Close(); }

void ResultStreamBase::Close() { handle->Close(); }

std::unique_ptr<ResultUnit> ResultStreamBase::FetchUnitInternal(
  sdb::ConnectionLock& lock) {
  auto& buffer = *handle->buffer;
  try {
    auto state = buffer.ReplenishBuffer(lock, *handle);
    if (state == QueryResultState::EXECUTION_ERROR) {
      return nullptr;
    }
    auto unit = buffer.Scan();
    if (!unit || unit->row_count == 0) {
      handle->EndQuery(lock);
      return nullptr;
    }
    return unit;
  } catch (const std::exception& ex) {
    handle->HandleFetchFailure(lock, ErrorData(ex));
  }
  return nullptr;
}

std::unique_ptr<ResultUnit> ResultStreamBase::FetchUnit() {
  if (!handle->context && !handle->HasError()) {
    // The stream ended cleanly. Keep reporting the end, the way TryFetch and
    // Poll do
    return nullptr;
  }
  std::unique_ptr<ResultUnit> unit;
  {
    auto lock = handle->LockContext();
    handle->CheckExecutableInternal(lock);
    unit = FetchUnitInternal(lock);
  }
  if (!unit || unit->row_count == 0) {
    if (!HasError()) {
      handle->buffer->AssertNoBlockedSinks();
    }
    Close();
    return nullptr;
  }
  return unit;
}

bool ResultStreamBase::HasError() const { return handle->HasError(); }

const std::string& ResultStreamBase::GetError() const {
  return handle->GetError();
}

const std::vector<LogicalType>& ResultStreamBase::GetTypes() const {
  return handle->GetTypes();
}

const std::vector<Identifier>& ResultStreamBase::GetNames() const {
  return handle->GetNames();
}

}  // namespace duckdb
