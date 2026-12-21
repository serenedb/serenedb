#include "iresearch/common/exception.hpp"
#include <absl/strings/str_cat.h>
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/types.hpp"

namespace duckdb {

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

} // namespace duckdb
