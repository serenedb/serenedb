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
#include "iresearch/common/unordered_map.hpp"
#include "iresearch/common/typedefs.hpp"

#include <absl/strings/str_cat.h>

#include <vector>
#include <stdexcept>
#include <exception>

namespace duckdb {
enum class PhysicalType : uint8_t;
struct LogicalType;
class Expression;
class ParsedExpression;
class QueryErrorContext;
class TableRef;
struct hugeint_t;
class optional_idx; // NOLINT: matching std style
struct QueryLocation;

inline void AssertRestrictFunction(const void *left_start, const void *left_end, const void *right_start,
                                   const void *right_end, const char *fname, int linenr) {
	// assert that the two pointers do not overlap
#ifdef DEBUG
	if (!(left_end <= right_start || right_end <= left_start)) {
		printf("ASSERT RESTRICT FAILED: %s:%d\n", fname, linenr);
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
	INVALID = 0,          // invalid type
	OUT_OF_RANGE = 1,     // value out of range error
	CONVERSION = 2,       // conversion/casting error
	UNKNOWN_TYPE = 3,     // unknown type
	DECIMAL = 4,          // decimal related
	MISMATCH_TYPE = 5,    // type mismatch
	DIVIDE_BY_ZERO = 6,   // divide by 0
	OBJECT_SIZE = 7,      // object size exceeded
	INVALID_TYPE = 8,     // incompatible for operation
	SERIALIZATION = 9,    // serialization
	TRANSACTION = 10,     // transaction management
	NOT_IMPLEMENTED = 11, // method not implemented
	EXPRESSION = 12,      // expression parsing
	CATALOG = 13,         // catalog related
	PARSER = 14,          // parser related
	PLANNER = 15,         // planner related
	SCHEDULER = 16,       // scheduler related
	EXECUTOR = 17,        // executor related
	CONSTRAINT = 18,      // constraint related
	INDEX = 19,           // index related
	STAT = 20,            // stat related
	CONNECTION = 21,      // connection related
	SYNTAX = 22,          // syntax related
	SETTINGS = 23,        // settings related
	BINDER = 24,          // binder related
	NETWORK = 25,         // network related
	OPTIMIZER = 26,       // optimizer related
	NULL_POINTER = 27,    // nullptr exception
	IO = 28,              // IO exception
	INTERRUPT = 29,       // interrupt
	FATAL = 30,           // Fatal exceptions are non-recoverable, and render the entire DB in an unusable state
	INTERNAL = 31,        // Internal exceptions indicate something went wrong internally (i.e. bug in the code base)
	INVALID_INPUT = 32,   // Input or arguments error
	OUT_OF_MEMORY = 33,   // out of memory
	PERMISSION = 34,      // insufficient permissions
	PARAMETER_NOT_RESOLVED = 35, // parameter types could not be resolved
	PARAMETER_NOT_ALLOWED = 36,  // parameter types not allowed
	DEPENDENCY = 37,             // dependency
	HTTP = 38,
	MISSING_EXTENSION = 39, // Thrown when an extension is used but not loaded
	AUTOLOAD = 40,          // Thrown when an extension fails to autoload
	SEQUENCE = 41,
	INVALID_CONFIGURATION =
	    42, // An invalid configuration was detected (e.g. a Secret param was missing, or a required setting not found)
	DATA_CORRUPTION = 43, // Data corruption was detected in persistent storage
	RESOURCE_IN_USE = 44  // A resource is already in use
};

class Exception : public std::runtime_error {
public:
	DUCKDB_API Exception(ExceptionType exception_type, std::string_view message);

	DUCKDB_API Exception(const unordered_map<string, string> &extra_info, ExceptionType exception_type,
	                     std::string_view message);

public:
	DUCKDB_API static string ExceptionTypeToString(ExceptionType type);
	DUCKDB_API static ExceptionType StringToExceptionType(std::string_view type);

	template <typename... ARGS>
	static string ConstructMessage(std::string_view msg, ARGS const &...params) {
		const std::size_t num_args = sizeof...(ARGS);
		if (num_args == 0) {
			return std::string(msg);
		}
		std::vector<ExceptionFormatValue> values;
		return ConstructMessageRecursive(msg, values, params...);
	}

	DUCKDB_API static unordered_map<string, string> InitializeExtraInfo(const Expression &expr);
	DUCKDB_API static unordered_map<string, string> InitializeExtraInfo(const ParsedExpression &expr);
	DUCKDB_API static unordered_map<string, string> InitializeExtraInfo(const QueryErrorContext &error_context);
	DUCKDB_API static unordered_map<string, string> InitializeExtraInfo(const TableRef &ref);
	DUCKDB_API static unordered_map<string, string> InitializeExtraInfo(QueryLocation error_location);
	DUCKDB_API static unordered_map<string, string> InitializeExtraInfo(std::string_view subtype,
	                                                                    QueryLocation error_location);

	//! Whether this exception type can occur during execution of a query
	DUCKDB_API static bool IsExecutionError(ExceptionType type);
	DUCKDB_API static string ToJSON(ExceptionType type, std::string_view message);

	DUCKDB_API static string ToJSON(const unordered_map<string, string> &extra_info, ExceptionType type,
	                                std::string_view message);

	DUCKDB_API static bool InvalidatesTransaction(ExceptionType exception_type);
	DUCKDB_API static bool InvalidatesDatabase(ExceptionType exception_type);

	DUCKDB_API static string ConstructMessageRecursive(std::string_view msg, std::vector<ExceptionFormatValue> &values);

	template <class T, typename... ARGS>
	static string ConstructMessageRecursive(std::string_view msg, std::vector<ExceptionFormatValue> &values,
	                                        const T &param, ARGS &&...params) {
		values.push_back(ExceptionFormatValue::CreateFormatValue(param));
		return ConstructMessageRecursive(msg, values, params...);
	}

	DUCKDB_API static bool UncaughtException();

	DUCKDB_API static string GetStackTrace(idx_t max_depth = 120);
	static string FormatStackTrace(std::string_view message = "") {
		return absl::StrCat(message, "\n", GetStackTrace());
	}

	DUCKDB_API static void SetQueryLocation(QueryLocation error_location, unordered_map<string, string> &extra_info);
};

//===--------------------------------------------------------------------===//
// Exception derived classes
//===--------------------------------------------------------------------===//
class ConnectionException : public Exception {
public:
	DUCKDB_API explicit ConnectionException(std::string_view msg);

	template <typename... ARGS>
	explicit ConnectionException(std::string_view msg, ARGS &&...params)
	    : ConnectionException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class PermissionException : public Exception {
public:
	DUCKDB_API explicit PermissionException(std::string_view msg);

	template <typename... ARGS>
	explicit PermissionException(std::string_view msg, ARGS &&...params)
	    : PermissionException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	template <typename... ARGS>
	static PermissionException WithDetail(std::string_view detail, std::string_view msg, ARGS &&...params) {
		return PermissionException(unordered_map<string, string> {{"detail", string(detail)}},
		                           ConstructMessage(msg, std::forward<ARGS>(params)...));
	}
	template <typename... ARGS>
	static PermissionException WithHint(std::string_view hint, std::string_view msg, ARGS &&...params) {
		return PermissionException(unordered_map<string, string> {{"hint", string(hint)}},
		                           ConstructMessage(msg, std::forward<ARGS>(params)...));
	}

private:
	DUCKDB_API PermissionException(const unordered_map<string, string> &extra_info, std::string_view msg);
};

class OutOfRangeException : public Exception {
public:
	DUCKDB_API explicit OutOfRangeException(std::string_view msg);

	template <typename... ARGS>
	explicit OutOfRangeException(std::string_view msg, ARGS &&...params)
	    : OutOfRangeException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
	DUCKDB_API OutOfRangeException(const int64_t value, const PhysicalType orig_type, const PhysicalType new_type);
	DUCKDB_API OutOfRangeException(const hugeint_t value, const PhysicalType orig_type, const PhysicalType new_type);
	DUCKDB_API OutOfRangeException(const double value, const PhysicalType orig_type, const PhysicalType new_type);
	DUCKDB_API OutOfRangeException(const PhysicalType var_type, const idx_t length);
};

class ObjectSizeException : public Exception {
public:
	DUCKDB_API explicit ObjectSizeException(std::string_view msg);

	template <typename... ARGS>
	explicit ObjectSizeException(std::string_view msg, ARGS &&...params)
	    : ObjectSizeException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class OutOfMemoryException : public Exception {
public:
	DUCKDB_API explicit OutOfMemoryException(std::string_view msg);

	template <typename... ARGS>
	explicit OutOfMemoryException(std::string_view msg, ARGS &&...params)
	    : OutOfMemoryException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

private:
	string ExtendOutOfMemoryError(std::string_view msg);
};

class SyntaxException : public Exception {
public:
	DUCKDB_API explicit SyntaxException(std::string_view msg);
	DUCKDB_API explicit SyntaxException(const unordered_map<string, string> &extra_info, std::string_view msg);

	template <typename... ARGS>
	explicit SyntaxException(std::string_view msg, ARGS &&...params)
	    : SyntaxException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class ConstraintException : public Exception {
public:
	DUCKDB_API explicit ConstraintException(std::string_view msg);

	template <typename... ARGS>
	explicit ConstraintException(std::string_view msg, ARGS &&...params)
	    : ConstraintException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class DependencyException : public Exception {
public:
	DUCKDB_API explicit DependencyException(std::string_view msg);

	template <typename... ARGS>
	explicit DependencyException(std::string_view msg, ARGS &&...params)
	    : DependencyException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class IOException : public Exception {
public:
	DUCKDB_API explicit IOException(std::string_view msg);

	DUCKDB_API explicit IOException(const unordered_map<string, string> &extra_info, std::string_view msg);
	explicit IOException(ExceptionType exception_type, std::string_view msg) : Exception(exception_type, msg) {
	}

	template <typename... ARGS>
	explicit IOException(std::string_view msg, ARGS &&...params)
	    : IOException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	template <typename... ARGS>
	explicit IOException(const unordered_map<string, string> &extra_info, std::string_view msg, ARGS &&...params)
	    : IOException(extra_info, ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class DataCorruptionException : public Exception {
public:
	DUCKDB_API explicit DataCorruptionException(std::string_view msg);

	template <typename... ARGS>
	explicit DataCorruptionException(std::string_view msg, ARGS &&...params)
	    : DataCorruptionException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class ResourceInUseException : public Exception {
public:
	DUCKDB_API explicit ResourceInUseException(std::string_view msg);

	template <typename... ARGS>
	explicit ResourceInUseException(std::string_view msg, ARGS &&...params)
	    : ResourceInUseException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class MissingExtensionException : public Exception {
public:
	DUCKDB_API explicit MissingExtensionException(std::string_view msg);

	template <typename... ARGS>
	explicit MissingExtensionException(std::string_view msg, ARGS &&...params)
	    : MissingExtensionException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class NotImplementedException : public Exception {
public:
	DUCKDB_API explicit NotImplementedException(std::string_view msg);
	explicit NotImplementedException(const unordered_map<string, string> &extra_info, std::string_view msg);

	template <typename... ARGS>
	explicit NotImplementedException(std::string_view msg, ARGS &&...params)
	    : NotImplementedException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
	template <typename... ARGS>
	explicit NotImplementedException(const unordered_map<string, string> &extra_info, std::string_view msg,
	                                 ARGS &&...params)
	    : NotImplementedException(extra_info, ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class AutoloadException : public Exception {
public:
	DUCKDB_API explicit AutoloadException(std::string_view extension_name, std::string_view message);
};

class SerializationException : public Exception {
public:
	DUCKDB_API explicit SerializationException(std::string_view msg);

	template <typename... ARGS>
	explicit SerializationException(std::string_view msg, ARGS &&...params)
	    : SerializationException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class SequenceException : public Exception {
public:
	DUCKDB_API explicit SequenceException(std::string_view msg);
	DUCKDB_API SequenceException(const unordered_map<string, string> &extra_info, std::string_view msg);

	template <typename... ARGS>
	explicit SequenceException(std::string_view msg, ARGS &&...params)
	    : SequenceException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	DUCKDB_API static SequenceException NotYetDefined();
	DUCKDB_API static SequenceException LimitReached(const Identifier &sequence, bool maximum, int64_t limit);
	DUCKDB_API static SequenceException OutOfBounds(const Identifier &sequence, int64_t value, int64_t min_value,
	                                                int64_t max_value);
};

class InterruptException : public Exception {
public:
	static constexpr const char *INTERRUPT_MESSAGE = "Interrupted!";
	DUCKDB_API InterruptException();
	DUCKDB_API explicit InterruptException(const string &message);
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

class InternalException : public Exception {
public:
	DUCKDB_API explicit InternalException(std::string_view msg);
	InternalException(const unordered_map<string, string> &extra_info, std::string_view msg);

	template <typename... ARGS>
	explicit InternalException(std::string_view msg, ARGS &&...params)
	    : InternalException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	template <typename... ARGS>
	explicit InternalException(const unordered_map<string, string> &extra_info, std::string_view msg, ARGS &&...params)
	    : InternalException(extra_info, ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class InvalidInputException : public Exception {
public:
	DUCKDB_API explicit InvalidInputException(std::string_view msg);
	DUCKDB_API explicit InvalidInputException(const unordered_map<string, string> &extra_info, std::string_view msg);

	template <typename... ARGS>
	explicit InvalidInputException(std::string_view msg, ARGS &&...params)
	    : InvalidInputException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	template <typename... ARGS>
	explicit InvalidInputException(const Expression &expr, std::string_view msg, ARGS &&...params)
	    : InvalidInputException(Exception::InitializeExtraInfo(expr),
	                            ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class ExecutorException : public Exception {
public:
	DUCKDB_API explicit ExecutorException(std::string_view msg);

	template <typename... ARGS>
	explicit ExecutorException(std::string_view msg, ARGS &&...params)
	    : ExecutorException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

class InvalidConfigurationException : public Exception {
public:
	DUCKDB_API explicit InvalidConfigurationException(std::string_view msg);

	DUCKDB_API explicit InvalidConfigurationException(const unordered_map<string, string> &extra_info,
	                                                  std::string_view msg);

	template <typename... ARGS>
	explicit InvalidConfigurationException(std::string_view msg, ARGS &&...params)
	    : InvalidConfigurationException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
	template <typename... ARGS>
	explicit InvalidConfigurationException(const Expression &expr, std::string_view msg, ARGS &&...params)
	    : InvalidConfigurationException(ConstructMessage(msg, std::forward<ARGS>(params)...),
	                                    Exception::InitializeExtraInfo(expr)) {
	}
};

class InvalidTypeException : public Exception {
public:
	DUCKDB_API InvalidTypeException(PhysicalType type, std::string_view msg);
	DUCKDB_API InvalidTypeException(const LogicalType &type, std::string_view msg);
	DUCKDB_API explicit InvalidTypeException(std::string_view msg);
};

class TypeMismatchException : public Exception {
public:
	DUCKDB_API TypeMismatchException(const PhysicalType type_1, const PhysicalType type_2, std::string_view msg);
	DUCKDB_API TypeMismatchException(const LogicalType &type_1, const LogicalType &type_2, std::string_view msg);
	DUCKDB_API TypeMismatchException(QueryLocation error_location, const LogicalType &type_1, const LogicalType &type_2,
	                                 std::string_view msg);
	DUCKDB_API explicit TypeMismatchException(std::string_view msg);
};

class ParameterNotAllowedException : public Exception {
public:
	DUCKDB_API explicit ParameterNotAllowedException(std::string_view msg);

	template <typename... ARGS>
	explicit ParameterNotAllowedException(std::string_view msg, ARGS &&...params)
	    : ParameterNotAllowedException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

//! Special exception that should be thrown in the binder if parameter types could not be resolved
//! This will cause prepared statements to be forcibly rebound with the actual parameter values
//! This exception is fatal if thrown outside of the binder (i.e. it should never be thrown outside of the binder)
class ParameterNotResolvedException : public Exception {
public:
	DUCKDB_API explicit ParameterNotResolvedException();
};

} // namespace duckdb
