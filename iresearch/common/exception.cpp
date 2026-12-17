#include "iresearch/common/exception.hpp"
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/exception/list.hpp"
#include "iresearch/common/stacktrace.hpp"

namespace duckdb {

Exception::Exception(ExceptionType exception_type, std::string_view message)
    : std::runtime_error(ToJSON(exception_type, message)) {
}

Exception::Exception(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, ExceptionType exception_type,
                     std::string_view message)
    : std::runtime_error(ToJSON(extra_info, exception_type, message)) {
}

std::string Exception::ToJSON(ExceptionType type, std::string_view message) {
	irs::containers::NodeHashMap<std::string, std::string> extra_info;
	return ToJSON(extra_info, type, message);
}

std::string Exception::ToJSON(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, ExceptionType type,
                         std::string_view message) {
#ifndef DUCKDB_DEBUG_STACKTRACE
	// by default we only enable stack traces for internal exceptions
	if (type == ExceptionType::INTERNAL)
#endif
	{
		auto extended_extra_info = extra_info;
		// We only want to add the stack trace pointers if they are not already present, otherwise the original
		// stack traces are lost
		if (extended_extra_info.find("stack_trace_pointers") == extended_extra_info.end() &&
		    extended_extra_info.find("stack_trace") == extended_extra_info.end()) {
			extended_extra_info["stack_trace_pointers"] = StackTrace::GetStacktracePointers();
		}
		return StringUtil::ExceptionToJSONMap(type, message, extended_extra_info);
	}
	return StringUtil::ExceptionToJSONMap(type, message, extra_info);
}

bool Exception::UncaughtException() {
#if __cplusplus >= 201703L
	return std::uncaught_exceptions() > 0;
#else
	return std::uncaught_exception();
#endif
}

bool Exception::InvalidatesTransaction(int sqlstate) {
	switch (ERRCODE_TO_CATEGORY(sqlstate)) {
	case ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION:
	case ERRCODE_CONNECTION_EXCEPTION:
		return false;
	default:
		return sqlstate != ERRCODE_OBJECT_IN_USE;
	}
}

bool Exception::InvalidatesDatabase(ExceptionType exception_type) {
	return exception_type == ExceptionType::FATAL;
}

std::string Exception::ConstructMessageRecursive(std::string_view msg, std::vector<ExceptionFormatValue> &values) {
#ifdef DEBUG
	// Verify that we have the required amount of values for the message
	idx_t parameter_count = 0;
	for (idx_t i = 0; i + 1 < msg.size(); i++) {
		if (msg[i] != '%') {
			continue;
		}
		if (msg[i + 1] == '%') {
			i++;
			continue;
		}
		parameter_count++;
	}
	if (parameter_count != values.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Primary exception: ", msg,
		                        "\nSecondary exception in ConstructMessageRecursive: Expected ", parameter_count,
		                        " parameters, received ", values.size()));
	}

#endif
	return ExceptionFormatValue::Format(msg, values);
}

struct ExceptionEntry {
	ExceptionType type;
	char text[48];
};

static constexpr ExceptionEntry EXCEPTION_MAP[] = {{ExceptionType::INVALID, "Invalid"},
                                                   {ExceptionType::IO, "IO"},
                                                   {ExceptionType::FATAL, "FATAL"},
                                                   {ExceptionType::INTERNAL, "INTERNAL"},
                                                   {ExceptionType::INVALID_INPUT, "Invalid Input"},
                                                   {ExceptionType::HTTP, "HTTP"}};

std::string_view Exception::ExceptionTypeToString(ExceptionType type) {
	for (auto &e : EXCEPTION_MAP) {
		if (e.type == type) {
			return e.text;
		}
	}
	return "Unknown";
}

ExceptionType Exception::StringToExceptionType(std::string_view type) {
	for (auto &e : EXCEPTION_MAP) {
		if (e.text == type) {
			return e.type;
		}
	}
	return ExceptionType::INVALID;
}

bool Exception::IsExecutionError(int sqlstate) {
	return ERRCODE_TO_CATEGORY(sqlstate) == ERRCODE_DATA_EXCEPTION;
}

bool Exception::IsSystemError(int sqlstate) {
	return sqlstate == ERRCODE_QUERY_CANCELED || sqlstate == ERRCODE_INTERNAL_ERROR ||
	       ERRCODE_TO_CATEGORY(sqlstate) == ERRCODE_INSUFFICIENT_RESOURCES;
}

void Exception::SetQueryLocation(QueryLocation error_location, irs::containers::NodeHashMap<std::string, std::string> &extra_info) {
	if (error_location.IsValid()) {
		// "position" is the start offset (kept for backwards compatibility with existing consumers)
		extra_info["position"] = absl::StrCat(error_location.offset);
		// "location" is the structured [start, length] source range
		extra_info["location"] = absl::StrCat("[", error_location.offset, ",", error_location.length, "]");
	}
}

IOException::IOException(std::string_view msg) : Exception(ExceptionType::IO, msg) {
}

IOException::IOException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, std::string_view msg)
    : Exception(extra_info, ExceptionType::IO, msg) {
}

FatalException::FatalException(ExceptionType type, std::string_view msg) : Exception(type, msg) {
	// FIXME: Make any log context available to add error logging.
}

} // namespace duckdb
