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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/result/buffered_data.hpp"
#include "server/session/result/unit.hpp"

namespace duckdb {

ResultStreamBase::ResultStreamBase(std::unique_ptr<QueryResult> result,
                                   const char* expected_format)
  : handle(std::move(result)) {
  if (!handle) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "Attempting to open a stream on a query result that does not exist"));
  }
  handle->ThrowIfError(
    "Attempting to open a stream on an unsuccessful query result\nError: ");
  if (handle->GetStatementProperties().result_eagerness ==
      ResultEagerness::FORCED) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Attempting to open a stream on a ",
              StatementTypeToString(handle->GetStatementType()),
              " statement, which completes before its result is returned"));
  }
  if (!handle->HasBufferedData()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Attempting to open a stream on a query result "
                            "that has no streaming buffer"));
  }
  if (handle->GetBufferedData().Decide(ResultLifetime::DRAINING) !=
      ResultLifetime::DRAINING) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Attempting to open a stream on a query result "
                            "that is being retained"));
  }
  if (std::string_view{handle->Format().Name()} != expected_format) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Attempting to open a \"", expected_format,
                            "\" stream on a query result in the \"",
                            handle->Format().Name(), "\" format"));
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
    handle->HandleFetchFailure(lock, irs::pg::ToSqlError(ex));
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

std::string ResultStreamBase::GetError() const { return handle->GetError(); }

const std::vector<LogicalType>& ResultStreamBase::GetTypes() const {
  return handle->GetTypes();
}

const std::vector<Identifier>& ResultStreamBase::GetNames() const {
  return handle->GetNames();
}

}  // namespace duckdb
