#include "iresearch/common/error_data.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/json_document.hpp"
#include "iresearch/common/query_location.hpp"
#include <string>
#include "iresearch/common/types.hpp"
#include "iresearch/common/stacktrace.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/query_error_context.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::string SqlState(int code) {
	std::string text(5, '0');
	for (int i = 0; i < 5; ++i) {
		text[i] = static_cast<char>(PGUNSIXBIT(code >> (6 * i)));
	}
	return text;
}

ErrorData::ErrorData() = default;

ErrorData::ErrorData(const std::exception &ex, const std::exception_ptr &ptr) {
	if (const auto *sql = dynamic_cast<const irs::SqlException *>(&ex)) {
		*this = ErrorData(sql->Error());
		return;
	}
	*this = ErrorData(std::string_view(ex.what()));
	exception_ptr = ptr;
}

ErrorData::ErrorData(irs::pg::SqlErrorData error_p)
    : error(std::make_unique<irs::pg::SqlErrorData>(std::move(error_p))) {
	final_message = ConstructFinalMessage();
}

ErrorData::ErrorData(std::string_view message) : error(std::make_unique<irs::pg::SqlErrorData>()) {
	if (message == std::bad_alloc().what()) {
		*error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_OUT_OF_MEMORY), ERR_MSG("Allocation failure"),
		                        ERR_HINT(OUT_OF_MEMORY_HINT));
		final_message = ConstructFinalMessage();
		return;
	}
	error->errcode = ERRCODE_INTERNAL_ERROR;
	error->errmsg = message;
	final_message = ConstructFinalMessage();
}

ErrorData::ErrorData(const ErrorData &other)
    : error(other.error ? std::make_unique<irs::pg::SqlErrorData>(*other.error) : nullptr),
      final_message(other.final_message), extra_info(other.extra_info), exception_ptr(other.exception_ptr) {
}

ErrorData &ErrorData::operator=(const ErrorData &other) {
	if (this != &other) {
		*this = ErrorData(other);
	}
	return *this;
}

const irs::pg::SqlErrorData &ErrorData::NoError() {
	static const irs::pg::SqlErrorData no_error;
	return no_error;
}

std::string ErrorData::ConstructFinalMessage(std::string_view query) const {
	const bool internal = IsInternal();
	std::string resolved_stack_trace;
	std::string_view stack_trace;
	if (auto entry = extra_info.find("stack_trace"); entry != extra_info.end()) {
		stack_trace = entry->second;
	} else if (!error->stack_trace_pointers.empty()) {
		resolved_stack_trace = StackTrace::ResolveStacktraceSymbols(error->stack_trace_pointers);
		stack_trace = resolved_stack_trace;
	}
	return absl::StrCat(
	    "ERROR ", SqlState(error->errcode), ": ",
	    query.empty() || !error->location.IsValid()
	        ? error->errmsg
	        : QueryErrorContext::Format(query, error->errmsg, optional_idx(error->location.offset),
	                                    error->location.length),
	    internal ? "\nThis error signals an assertion failure within SereneDB. This usually occurs due "
	               "to unexpected conditions or errors in the program's logic.\nPlease open an issue "
	               "at https://github.com/serenedb/serenedb/issues"
	             : "",
	    stack_trace.empty() ? "" : "\n\nStack Trace:\n", stack_trace);
}

void ErrorData::Throw(std::string_view prepended_message) const {
	D_ASSERT(error);
	if (exception_ptr && prepended_message.empty()) {
		std::rethrow_exception(exception_ptr);
	}
	auto copy = *error;
	copy.errmsg = absl::StrCat(prepended_message, copy.errmsg);
	irs::CompleteSqlError(copy);
	throw irs::SqlException {std::move(copy), error->source};
}

void ErrorData::Merge(const ErrorData &other) {
	if (!other.HasError()) {
		return;
	}
	if (!HasError()) {
		*this = other;
		return;
	}
	if (other.Code() == ERRCODE_INTERNAL_ERROR) {
		error->errcode = other.error->errcode;
	}
	absl::StrAppend(&final_message, "\n\n", other.Message());
}

void ErrorData::ConvertErrorToJSON() {
	if (!final_message.empty() && final_message[0] == '{') {
		return;
	}
	const auto &data = Error();
	JSONStringWriter writer(JSONWriteFlags::ALLOW_INVALID_UNICODE);
	const auto field = [&](std::string_view key, std::string_view value) {
		if (!value.empty()) {
			writer.Key(key);
			writer.String(value);
		}
	};
	writer.StartObject();
	field("sqlstate", SqlState(data.errcode));
	field("message", data.errmsg);
	field("detail", data.errdetail);
	field("hint", data.errhint);
	field("context", data.context);
	field("schema", data.schema_name);
	field("table", data.table_name);
	field("column", data.column_name);
	field("datatype", data.datatype_name);
	field("constraint", data.constraint_name);
	if (data.location.IsValid()) {
		field("position", absl::StrCat(data.location.offset));
	}
	for (auto &entry : extra_info) {
		field(entry.first, entry.second);
	}
	writer.EndObject();
	final_message = writer.ToString();
}

void ErrorData::FinalizeError() {
	if (error && !error->stack_trace_pointers.empty() && !extra_info.contains("stack_trace")) {
		extra_info["stack_trace"] = StackTrace::ResolveStacktraceSymbols(error->stack_trace_pointers);
	}
}

void ErrorData::AddErrorLocation(std::string_view query) {
	final_message = ConstructFinalMessage(query);
}

void ErrorData::AddContext(std::string_view line) {
	if (!error) {
		return;
	}
	error->context = error->context.empty() ? std::string(line) : absl::StrCat(error->context, "\n", line);
	exception_ptr = nullptr;
}

void ErrorData::AddQueryLocation(QueryLocation query_location) {
	if (query_location.IsValid()) {
		Exception::SetQueryLocation(query_location, extra_info);
		if (error) {
			error->location = {query_location.offset, query_location.length};
		}
	}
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

ErrorData BuildErrorData(absl::FunctionRef<void(irs::pg::SqlErrorData &)> fill, std::source_location location) {
	irs::pg::SqlErrorData data;
	data.errcode = ERRCODE_INTERNAL_ERROR;
	fill(data);
	data.source = location;
	irs::CompleteSqlError(data);
	return ErrorData(std::move(data));
}

} // namespace duckdb
