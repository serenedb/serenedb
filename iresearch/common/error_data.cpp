#include "iresearch/common/error_data.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/to_string.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/stacktrace.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/query_error_context.hpp"
#include "iresearch/parser/tableref.hpp"

#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

#include <stdexcept>

namespace duckdb {
namespace {

idx_t ParseLocationNumber(std::string_view text) {
	idx_t result;
	auto [end, ec] = fast_float::from_chars(text.data(), text.data() + text.size(), result);
	if (ec == std::errc::invalid_argument) {
		throw std::invalid_argument("stoull");
	}
	if (ec == std::errc::result_out_of_range) {
		throw std::out_of_range("stoull");
	}
	return result;
}

} // namespace

ErrorData::ErrorData() : initialized(false), type(ExceptionType::INVALID) {
}

ErrorData::ErrorData(const std::exception &ex, const std::exception_ptr &ptr) : ErrorData(ex.what()) {
	this->exception_ptr = ptr;
}

ErrorData::ErrorData(ExceptionType type, std::string message)
    : initialized(true), type(type), raw_message(SanitizeErrorMessage(std::move(message))) {
	// In the case of ExceptionType::INTERNAL, the stack trace is part of the final message.
	// To construct it, we need to access extra_info, which has to be initialized first.
	// Thus, we only set final_message in the constructor's body.
	final_message = ConstructFinalMessage();
}

ErrorData::ErrorData(std::string_view message) : initialized(true), type(ExceptionType::INVALID) {
	// parse the constructed JSON
	if (message.empty() || message[0] != '{') {
		// Not a JSON-formatted message.
		// Use the message as a raw Exception message and leave the type as uninitialized.
		if (message == std::bad_alloc().what()) {
			type = ExceptionType::OUT_OF_MEMORY;
			raw_message = "Allocation failure";
		} else {
			raw_message = message;
		}
		final_message = ConstructFinalMessage();
		return;
	}

	// JSON-formatted message.
	auto info = StringUtil::ParseJSONMap(message);
	for (auto &entry : info) {
		if (entry.first == "exception_type") {
			type = Exception::StringToExceptionType(entry.second);
		} else if (entry.first == "exception_message") {
			raw_message = SanitizeErrorMessage(entry.second);
		} else {
			extra_info[entry.first] = entry.second;
		}
	}
	final_message = ConstructFinalMessage();
}

string ErrorData::SanitizeErrorMessage(string error) {
	return StringUtil::Replace(std::move(error), std::string_view("\0", 1), "\\0");
}

string ErrorData::ConstructFinalMessage() const {
	const bool typed = type != ExceptionType::UNKNOWN_TYPE;
	auto error = absl::StrCat(typed ? Exception::ExceptionTypeToString(type) : string(), typed ? " " : "", "Error: ",
	                          raw_message);
	if (type == ExceptionType::INTERNAL) {
		error += "\nThis error signals an assertion failure within SereneDB. This usually occurs due to "
		         "unexpected conditions or errors in the program's logic.\nPlease open an issue at "
		         "https://github.com/serenedb/serenedb/issues";

		// Ensure that we print the stack trace for internal and fatal exceptions.
		auto entry = extra_info.find("stack_trace_pointers");
		if (entry != extra_info.end()) {
			absl::StrAppend(&error, "\n\nStack Trace:\n", StackTrace::ResolveStacktraceSymbols(entry->second));
		}
	}
	return error;
}

void ErrorData::Throw(std::string_view prepended_message) const {
	D_ASSERT(initialized);
	try {
		if (exception_ptr) {
			std::rethrow_exception(exception_ptr);
		}
	} catch (const Exception &) {
		if (prepended_message.empty()) {
			throw;
		}
	}
	throw Exception(extra_info, type, absl::StrCat(prepended_message, raw_message));
}

const ExceptionType &ErrorData::Type() const {
	D_ASSERT(initialized);
	return this->type;
}

void ErrorData::Merge(const ErrorData &other) {
	if (!other.HasError()) {
		return;
	}
	if (!HasError()) {
		*this = other;
		return;
	}
	if (Exception::InvalidatesDatabase(other.Type()) || other.type == ExceptionType::INTERNAL) {
		// inherit severe types
		type = other.type;
	}
	absl::StrAppend(&final_message, "\n\n", other.Message());
}

void ErrorData::ConvertErrorToJSON() {
	if (!raw_message.empty() && raw_message[0] == '{') {
		// empty or already JSON
		return;
	}
	raw_message = StringUtil::ExceptionToJSONMap(type, raw_message, extra_info);
	final_message = raw_message;
}

void ErrorData::FinalizeError() {
	auto entry = extra_info.find("stack_trace_pointers");
	if (entry != extra_info.end()) {
		auto stack_trace = StackTrace::ResolveStacktraceSymbols(entry->second);
		extra_info["stack_trace"] = std::move(stack_trace);
		extra_info.erase("stack_trace_pointers");
	}
}

void ErrorData::AddErrorLocation(std::string_view query) {
	if (!query.empty()) {
		auto entry = extra_info.find("position");
		if (entry != extra_info.end()) {
			// the query location (if present) carries the length so we can underline the full source range
			idx_t error_length = 0;
			auto location_entry = extra_info.find("location");
			if (location_entry != extra_info.end()) {
				auto comma = location_entry->second.find(',');
				if (comma != string::npos) {
					// value is formatted as "[start,length]"
					error_length = ParseLocationNumber(std::string_view(location_entry->second).substr(comma + 1));
				}
				extra_info.erase(location_entry);
			}
			raw_message =
			    QueryErrorContext::Format(query, raw_message, ParseLocationNumber(entry->second), error_length);
			extra_info.erase(entry);
		}
	}
	{
		auto entry = extra_info.find("stack_trace");
		if (entry != extra_info.end() && !entry->second.empty()) {
			absl::StrAppend(&raw_message, "\n\nStack Trace:\n", entry->second);
			entry->second = "";
		}
	}
	final_message = ConstructFinalMessage();
}

void ErrorData::AddQueryLocation(QueryLocation query_location) {
	Exception::SetQueryLocation(query_location, extra_info);
}

void ErrorData::AddQueryLocation(QueryErrorContext error_context) {
	AddQueryLocation(error_context.query_location);
}

void ErrorData::AddQueryLocation(const ParsedExpression &ref) {
	AddQueryLocation(ref.GetQueryLocation());
}

void ErrorData::AddQueryLocation(const TableRef &ref) {
	AddQueryLocation(ref.query_location);
}

} // namespace duckdb
