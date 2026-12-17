//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/exception.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/assert.hpp"
#include "iresearch/common/exception_format_value.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#include <absl/strings/str_cat.h>

#include <cstdio>
#include <vector>
#include <stdexcept>
#include <exception>

namespace duckdb {
struct LogicalType;
struct hugeint_t;
class optional_idx; // NOLINT: matching std style
struct QueryLocation;

inline void AssertRestrictFunction(const void *left_start, const void *left_end, const void *right_start,
                                   const void *right_end, const char *fname, int linenr) {
	// assert that the two pointers do not overlap
#ifdef DEBUG
	if (!(left_end <= right_start || right_end <= left_start)) {
		std::fputs(absl::StrCat("ASSERT RESTRICT FAILED: ", fname, ":", linenr, "\n").c_str(), stdout);
		D_ASSERT(0);
	}
#endif
}

#define ASSERT_RESTRICT(left_start, left_end, right_start, right_end)                                                  \
	AssertRestrictFunction(left_start, left_end, right_start, right_end, __FILE__, __LINE__)

//===--------------------------------------------------------------------===//
// Exception Types
//===--------------------------------------------------------------------===//

enum class ExceptionType : uint8_t {
	INVALID = 0,
	IO = 28,
	FATAL = 30,
	INTERNAL = 31,
	INVALID_INPUT = 32,
	HTTP = 38,
};

class Exception : public std::runtime_error {
public:
	DUCKDB_API Exception(ExceptionType exception_type, std::string_view message);

	DUCKDB_API Exception(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, ExceptionType exception_type,
	                     std::string_view message);

public:
	DUCKDB_API static std::string_view ExceptionTypeToString(ExceptionType type);
	DUCKDB_API static ExceptionType StringToExceptionType(std::string_view type);

	template <typename... ARGS>
	static std::string ConstructMessage(std::string_view msg, ARGS const &...params) {
		const std::size_t num_args = sizeof...(ARGS);
		if (num_args == 0) {
			return std::string(msg);
		}
		std::vector<ExceptionFormatValue> values;
		return ConstructMessageRecursive(msg, values, params...);
	}

	//! Whether this exception type can occur during execution of a query
	DUCKDB_API static bool IsExecutionError(int sqlstate);
	DUCKDB_API static bool IsSystemError(int sqlstate);
	DUCKDB_API static std::string ToJSON(ExceptionType type, std::string_view message);

	DUCKDB_API static std::string ToJSON(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, ExceptionType type,
	                                std::string_view message);

	DUCKDB_API static bool InvalidatesTransaction(int sqlstate);
	DUCKDB_API static bool InvalidatesDatabase(ExceptionType exception_type);

	DUCKDB_API static std::string ConstructMessageRecursive(std::string_view msg, std::vector<ExceptionFormatValue> &values);

	template <class T, typename... ARGS>
	static std::string ConstructMessageRecursive(std::string_view msg, std::vector<ExceptionFormatValue> &values,
	                                        const T &param, ARGS &&...params) {
		values.push_back(ExceptionFormatValue::CreateFormatValue(param));
		return ConstructMessageRecursive(msg, values, params...);
	}

	DUCKDB_API static bool UncaughtException();

	DUCKDB_API static void SetQueryLocation(QueryLocation error_location, irs::containers::NodeHashMap<std::string, std::string> &extra_info);
};

//===--------------------------------------------------------------------===//
// Exception derived classes
//===--------------------------------------------------------------------===//
inline constexpr std::string_view OUT_OF_MEMORY_HINT =
    "Possible solutions:\n"
    "* Reducing the number of threads (SET threads=X)\n"
    "* Disabling insertion-order preservation (SET preserve_insertion_order=false)\n"
    "* Increasing the memory limit (SET memory_limit='...GB')";

class IOException : public Exception {
public:
	DUCKDB_API explicit IOException(std::string_view msg);

	DUCKDB_API explicit IOException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, std::string_view msg);
	explicit IOException(ExceptionType exception_type, std::string_view msg) : Exception(exception_type, msg) {
	}

	template <typename... ARGS>
	explicit IOException(std::string_view msg, ARGS &&...params)
	    : IOException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	template <typename... ARGS>
	explicit IOException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, std::string_view msg, ARGS &&...params)
	    : IOException(extra_info, ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class FatalException : public Exception {
public:
	explicit FatalException(std::string_view msg) : FatalException(ExceptionType::FATAL, msg) {
	}
	template <typename... ARGS>
	explicit FatalException(std::string_view msg, ARGS &&...params)
	    : FatalException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

protected:
	DUCKDB_API explicit FatalException(ExceptionType type, std::string_view msg);
	template <typename... ARGS>
	explicit FatalException(ExceptionType type, std::string_view msg, ARGS &&...params)
	    : FatalException(type, ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

} // namespace duckdb
