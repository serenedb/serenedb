//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/error_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/exception.hpp"
#include <memory>
#include <string>
#include <exception>

namespace irs::pg {
struct SqlErrorData;
}

namespace duckdb {
class ParsedExpression;
class TableRef;

class ErrorData {
public:
	//! Not initialized, default constructor
	DUCKDB_API ErrorData();
	//! From std::exception
	DUCKDB_API
	ErrorData(const std::exception &ex, // NOLINT: allow implicit construction from exception
	          const std::exception_ptr &ptr = std::current_exception());
	//! From a raw string and exception type
	DUCKDB_API ErrorData(ExceptionType type, std::string raw_message);
	//! From a raw string
	DUCKDB_API explicit ErrorData(std::string_view raw_message);

public:
	//! Throw the error
	[[noreturn]] DUCKDB_API void Throw(std::string_view prepended_message = "") const;
	//! Get the internal exception type of the error.
	DUCKDB_API const ExceptionType &Type() const;
	//! Used in clients like C-API, creates the final message and returns a reference to it
	DUCKDB_API const std::string &Message() const {
		return final_message;
	}
	DUCKDB_API const std::string &RawMessage() const {
		return raw_message;
	}
	DUCKDB_API void Merge(const ErrorData &other);

	//! Returns true, if this error data contains an exception, else false.
	inline bool HasError() const {
		return initialized;
	}
	const irs::containers::NodeHashMap<std::string, std::string> &ExtraInfo() const {
		return extra_info;
	}

	const irs::pg::SqlErrorData *SqlError() const {
		return sql_error.get();
	}

	DUCKDB_API void FinalizeError();
	DUCKDB_API void AddErrorLocation(std::string_view query);
	DUCKDB_API void ConvertErrorToJSON();

	DUCKDB_API void AddQueryLocation(QueryLocation query_location);
	DUCKDB_API void AddQueryLocation(QueryErrorContext error_context);
	DUCKDB_API void AddQueryLocation(const ParsedExpression &ref);
	DUCKDB_API void AddQueryLocation(const TableRef &ref);

private:
	//! Whether this ErrorData contains an exception or not
	bool initialized;
	//! The ExceptionType of the preserved exception
	ExceptionType type;
	//! The message the exception was constructed with (does not contain the Exception Type)
	std::string raw_message;
	std::string final_message;
	//! Extra exception info
	irs::containers::NodeHashMap<std::string, std::string> extra_info;
	//! Original exception
	std::exception_ptr exception_ptr;
	std::shared_ptr<const irs::pg::SqlErrorData> sql_error;

private:
	DUCKDB_API static std::string SanitizeErrorMessage(std::string error);
	DUCKDB_API std::string ConstructFinalMessage() const;
};

} // namespace duckdb
