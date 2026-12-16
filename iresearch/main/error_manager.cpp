#include "iresearch/main/error_manager.hpp"
#include "iresearch/main/config.hpp"
#include "utf8proc_wrapper.hpp"
#include "iresearch/common/exception/list.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/string.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

struct DefaultError {
	ErrorType type;
	const char *error;
};

static const DefaultError internal_errors[] = {
    {ErrorType::INVALIDATED_TRANSACTION,
     "current transaction is aborted, commands ignored until end of transaction block"},
    {ErrorType::INVALIDATED_DATABASE, "Failed: database has been invalidated because of a previous fatal error. The "
                                      "database must be restarted prior to being used again.\n"},
    {ErrorType::INVALID, nullptr}};

std::string ErrorManager::FormatExceptionRecursive(ErrorType error_type, std::vector<ExceptionFormatValue> &values) {
	if (error_type >= ErrorType::ERROR_COUNT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Invalid error type passed to ErrorManager::FormatError"));
	}
	auto entry = custom_errors.find(error_type);
	std::string error;
	if (entry != custom_errors.end()) {
		// Error was overwritten.
		error = entry->second;
		return ExceptionFormatValue::Format(error, values);
	}

	// Error was not overwritten.
	error = internal_errors[int(error_type)].error;

	if (error_type != ErrorType::INVALIDATED_DATABASE) {
		return ExceptionFormatValue::Format(error, values);
	}

	for (const auto &val : values) {
		if (absl::StrContains(val.str_val, error)) {
			error = "%s";
			return ExceptionFormatValue::Format(error, values);
		}
	}
	error += "Original error: \"%s\"";
	return ExceptionFormatValue::Format(error, values);
}

irs::pg::SqlErrorData ErrorManager::InvalidUnicodeError(std::string_view input, std::string_view context) {
	UnicodeInvalidReason reason;
	size_t pos;
	auto unicode = Utf8Proc::Analyze(input.data(), input.size(), &reason, &pos);
	if (unicode != UnicodeType::INVALID) {
		return SQL_ERROR_DATA(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                      ERR_MSG("Invalid unicode error thrown but no invalid unicode detected in ", context));
	}
	const auto base_message = [&]() -> std::string_view {
		switch (reason) {
		case UnicodeInvalidReason::BYTE_MISMATCH:
			return "Invalid unicode (byte sequence mismatch)";
		case UnicodeInvalidReason::INVALID_UNICODE:
			return "Invalid unicode";
		default:
			return {};
		}
	}();
	return SQL_ERROR_DATA(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
	                      ERR_MSG(base_message, " detected in ", context));
}

FatalException ErrorManager::InvalidatedDatabase(ClientContext &context, const std::string &invalidated_msg) {
	return FatalException(ErrorManager::FormatException(context, ErrorType::INVALIDATED_DATABASE, invalidated_msg));
}

irs::pg::SqlErrorData ErrorManager::InvalidatedTransaction(ClientContext &context) {
	return SQL_ERROR_DATA(ERR_CODE(ERRCODE_IN_FAILED_SQL_TRANSACTION),
	                      ERR_MSG(ErrorManager::FormatException(context, ErrorType::INVALIDATED_TRANSACTION)));
}

ErrorManager &ErrorManager::Get(ClientContext &context) {
	return *DBConfig::GetConfig(context).error_manager;
}

} // namespace duckdb
