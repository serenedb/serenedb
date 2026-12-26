////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/enums/query_result_state.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/main/result_format.hpp"
#include "iresearch/main/result_unit.hpp"

#include <functional>

namespace duckdb {

//! Opening a stream settles retention on draining and consumes the handle: no random access
class ResultStreamBase {
public:
	//! Opens a stream on a submitted query. Throws InvalidInputException when the handle carries an
	//! error, when its retention is already retained, when the planner marked the statement as
	//! completing before its result is returned, or when the result's format is not the expected one.
	//! A throw consumes the handle: it is destroyed with this object, which ends the query
	DUCKDB_API ResultStreamBase(std::unique_ptr<QueryResult> result, const char *expected_format);
	DUCKDB_API virtual ~ResultStreamBase();
	ResultStreamBase(const ResultStreamBase &) = delete;
	ResultStreamBase &operator=(const ResultStreamBase &) = delete;

public:
	//! Ends the stream. Idempotent; the destructor calls it
	DUCKDB_API void Close();

	DUCKDB_API bool HasError() const;
	DUCKDB_API const std::string &GetError() const;
	const ErrorData &GetErrorObject() const {
		return handle->GetErrorObject();
	}

	DUCKDB_API const std::vector<LogicalType> &GetTypes() const;
	DUCKDB_API const std::vector<Identifier> &GetNames() const;

	//! Test hook: the buffer this stream drains
	BufferedData &GetBufferedData() {
		return handle->GetBufferedData();
	}

protected:
	DUCKDB_API std::unique_ptr<ResultUnit> FetchUnit();

private:
	std::unique_ptr<ResultUnit> FetchUnitInternal(ClientContextLock &lock);

private:
	//! The handle of the query this stream drains. Never handed out
	std::unique_ptr<QueryResult> handle;
};

template <class FORMAT = ChunkFormat>
class QueryResultStream : public ResultStreamBase {
public:
	explicit QueryResultStream(std::unique_ptr<QueryResult> result) : ResultStreamBase(std::move(result), FORMAT::NAME) {
	}

public:
	//! Runs tasks on the calling thread until a payload is buffered or the stream ends. Returns null
	//! at the end of the stream, and on an execution error, which is recorded on the stream. After a
	//! clean end it keeps returning null; after an error it throws
	std::unique_ptr<typename FORMAT::T> Fetch() {
		return FORMAT::UnpackUnit(FetchUnit());
	}
};

} // namespace duckdb
