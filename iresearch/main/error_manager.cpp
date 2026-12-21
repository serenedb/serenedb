#include "iresearch/main/error_manager.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/utils/utf8_utils.hpp"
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
		throw InternalException("Invalid error type passed to ErrorManager::FormatError");
	}
	std::string error = internal_errors[int(error_type)].error;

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

InvalidInputException ErrorManager::InvalidUnicodeError(std::string_view input, std::string_view context) {
	irs::utf8_utils::UnicodeInvalidReason reason;
	size_t pos;
	auto unicode = irs::utf8_utils::Analyze(input.data(), input.size(), &reason, &pos);
	if (unicode != irs::utf8_utils::UnicodeType::Invalid) {
		return InvalidInputException(
		    absl::StrCat("Invalid unicode error thrown but no invalid unicode detected in ", context));
	}
	const auto base_message = [&]() -> std::string_view {
		switch (reason) {
		case irs::utf8_utils::UnicodeInvalidReason::ByteMismatch:
			return "Invalid unicode (byte sequence mismatch)";
		case irs::utf8_utils::UnicodeInvalidReason::InvalidUnicode:
			return "Invalid unicode";
		default:
			return {};
		}
	}();
	return InvalidInputException(absl::StrCat(base_message, " detected in ", context));
}

FatalException ErrorManager::InvalidatedDatabase(ClientContext &context, const std::string &invalidated_msg) {
	return FatalException(ErrorManager::FormatException(context, ErrorType::INVALIDATED_DATABASE, invalidated_msg));
}

TransactionException ErrorManager::InvalidatedTransaction(ClientContext &context) {
	return TransactionException(ErrorManager::FormatException(context, ErrorType::INVALIDATED_TRANSACTION));
}

ErrorManager &ErrorManager::Get(ClientContext &context) {
	return *DBConfig::GetConfig(context).error_manager;
}

} // namespace duckdb
