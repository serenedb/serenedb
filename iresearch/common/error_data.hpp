//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/error_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/exception.hpp"
#include <string>
#include "iresearch/utils/pg/sql_error.hpp"
#include <exception>
#include <memory>

namespace duckdb {
class ParsedExpression;
class QueryErrorContext;
class TableRef;

std::string SqlState(int code);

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
	DUCKDB_API explicit ErrorData(irs::pg::SqlErrorData error);
	//! From a raw string
	DUCKDB_API explicit ErrorData(std::string_view raw_message);
	DUCKDB_API ErrorData(const ErrorData &other);
	DUCKDB_API ErrorData &operator=(const ErrorData &other);
	ErrorData(ErrorData &&other) noexcept = default;
	ErrorData &operator=(ErrorData &&other) noexcept = default;

public:
	//! Throw the error
	[[noreturn]] DUCKDB_API void Throw(std::string_view prepended_message = "") const;
	//! Get the internal exception type of the error.
	DUCKDB_API const ExceptionType &Type() const;
	int Code() const {
		return Error().errcode;
	}
	const irs::pg::SqlErrorData &Error() const {
		return error ? *error : NoError();
	}
	//! Used in clients like C-API, creates the final message and returns a reference to it
	DUCKDB_API const std::string &Message() const {
		return final_message;
	}
	DUCKDB_API const std::string &RawMessage() const {
		return Error().errmsg;
	}
	DUCKDB_API void Merge(const ErrorData &other);
	bool IsInternal() const {
		return type == ExceptionType::INTERNAL || !Error().stack_trace_pointers.empty();
	}

	//! Returns true, if this error data contains an exception, else false.
	inline bool HasError() const {
		return static_cast<bool>(error);
	}
	const irs::containers::NodeHashMap<std::string, std::string> &ExtraInfo() const {
		return extra_info;
	}
	irs::containers::NodeHashMap<std::string, std::string> &ExtraInfo() {
		return extra_info;
	}

	DUCKDB_API void FinalizeError();
	DUCKDB_API void AddErrorLocation(std::string_view query);
	DUCKDB_API void AddContext(std::string_view line);
	DUCKDB_API void ConvertErrorToJSON();

	DUCKDB_API void AddQueryLocation(QueryLocation query_location);
	DUCKDB_API void AddQueryLocation(QueryErrorContext error_context);
	DUCKDB_API void AddQueryLocation(const ParsedExpression &ref);
	DUCKDB_API void AddQueryLocation(const TableRef &ref);

private:
	//! The ExceptionType of the preserved exception
	ExceptionType type;
	std::unique_ptr<irs::pg::SqlErrorData> error;
	//! The final message (stored in the preserved error for compatibility reasons with C-API)
	std::string final_message;
	//! Extra exception info
	irs::containers::NodeHashMap<std::string, std::string> extra_info;
	//! Original exception
	std::exception_ptr exception_ptr;

private:
	DUCKDB_API static const irs::pg::SqlErrorData &NoError();
	DUCKDB_API static std::string SanitizeErrorMessage(std::string error);
	DUCKDB_API std::string ConstructFinalMessage(std::string_view query = {}) const;
};

template <typename Build>
[[gnu::cold, gnu::noinline]] ErrorData BuildErrorData(Build build,
                                                      std::source_location location = std::source_location::current()) {
	auto data = build();
	data.source = location;
	irs::CompleteSqlError(data);
	return ErrorData(std::move(data));
}

} // namespace duckdb

#define ERROR_DATA(...) ::duckdb::BuildErrorData(SQL_ERROR_BUILDER(__VA_ARGS__))
