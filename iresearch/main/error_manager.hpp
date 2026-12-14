//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/error_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/exception.hpp"
#include <map>
#include "iresearch/common/types/string.hpp"

namespace duckdb {
class ClientContext;
class DatabaseInstance;
class TransactionException;

enum class ErrorType : uint16_t {
	// error message types
	INVALIDATED_TRANSACTION = 0,
	INVALIDATED_DATABASE = 1,

	// this should always be the last value
	ERROR_COUNT,
	INVALID = 65535,
};

//! The error manager class is responsible for formatting error messages
//! It allows for error messages to be overridden by extensions and clients
class ErrorManager {
public:
	template <typename... ARGS>
	std::string FormatException(ErrorType error_type, ARGS &&...params) {
		std::vector<ExceptionFormatValue> values;
		return FormatExceptionRecursive(error_type, values, std::forward<ARGS>(params)...);
	}

	DUCKDB_API std::string FormatExceptionRecursive(ErrorType error_type, std::vector<ExceptionFormatValue> &values);

	template <class T, typename... ARGS>
	std::string FormatExceptionRecursive(ErrorType error_type, std::vector<ExceptionFormatValue> &values, const T &param,
	                                ARGS &&...params) {
		values.push_back(ExceptionFormatValue::CreateFormatValue<T>(param));
		return FormatExceptionRecursive(error_type, values, std::forward<ARGS>(params)...);
	}

	template <typename... ARGS>
	static std::string FormatException(ClientContext &context, ErrorType error_type, ARGS &&...params) {
		return Get(context).FormatException(error_type, std::forward<ARGS>(params)...);
	}

	DUCKDB_API static InvalidInputException InvalidUnicodeError(std::string_view input, std::string_view context);

	DUCKDB_API static FatalException InvalidatedDatabase(ClientContext &context, const std::string &invalidated_msg);

	DUCKDB_API static TransactionException InvalidatedTransaction(ClientContext &context);

	DUCKDB_API static ErrorManager &Get(ClientContext &context);

private:
	std::map<ErrorType, std::string> custom_errors;
};
} // namespace duckdb
