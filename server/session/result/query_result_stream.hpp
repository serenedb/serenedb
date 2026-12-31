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

#pragma once

#include <functional>

#include "server/session/result/format.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_state.hpp"
#include "server/session/result/unit.hpp"

namespace duckdb {

//! Opening a stream settles retention on draining and consumes the handle: no
//! random access
class ResultStreamBase {
 public:
  //! Opens a stream on a submitted query. Throws the error the handle carries,
  //! and an error of its own when the retention is already retained, when the
  //! planner marked the statement as completing before its result is returned,
  //! or when the result's format is not the expected one. A throw consumes the
  //! handle: it is destroyed with this object, which ends the query
  ResultStreamBase(std::unique_ptr<QueryResult> result,
                   const char* expected_format);
  virtual ~ResultStreamBase();
  ResultStreamBase(const ResultStreamBase&) = delete;
  ResultStreamBase& operator=(const ResultStreamBase&) = delete;

 public:
  //! Ends the stream. Idempotent; the destructor calls it
  void Close() { handle->Close(); }

  bool HasError() const { return handle->HasError(); }
  std::string GetError() const { return handle->GetError(); }
  const irs::pg::SqlErrorData& GetErrorObject() const {
    return handle->GetErrorObject();
  }

  const std::vector<LogicalType>& GetTypes() const {
    return handle->GetTypes();
  }
  const std::vector<Identifier>& GetNames() const { return handle->GetNames(); }

  //! Test hook: the buffer this stream drains
  BufferedData& GetBufferedData() { return handle->GetBufferedData(); }

 protected:
  std::unique_ptr<ResultUnit> FetchUnit();

 private:
  std::unique_ptr<ResultUnit> FetchUnitInternal(sdb::ConnectionLock& lock);

 private:
  //! The handle of the query this stream drains. Never handed out
  std::unique_ptr<QueryResult> handle;
};

template<typename FORMAT = ChunkFormat>
class QueryResultStream : public ResultStreamBase {
 public:
  explicit QueryResultStream(std::unique_ptr<QueryResult> result)
    : ResultStreamBase(std::move(result), FORMAT::NAME) {}

 public:
  //! Runs tasks on the calling thread until a payload is buffered or the stream
  //! ends. Returns null at the end of the stream, and on an execution error,
  //! which is recorded on the stream. After a clean end it keeps returning
  //! null; after an error it throws
  std::unique_ptr<typename FORMAT::T> Fetch() {
    return FORMAT::UnpackUnit(FetchUnit());
  }
};

}  // namespace duckdb
