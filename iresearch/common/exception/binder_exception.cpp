#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/function.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

BinderException::BinderException(const std::string &msg) : Exception(ExceptionType::BINDER, msg) {
}

BinderException::BinderException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, const std::string &msg)
    : Exception(extra_info, ExceptionType::BINDER, msg) {
}

BinderException BinderException::ColumnNotFound(const Identifier &name, const std::vector<Identifier> &similar_bindings,
                                                bool from_clause, QueryErrorContext context) {
	auto extra_info = Exception::InitializeExtraInfo("COLUMN_NOT_FOUND", context.query_location);
	extra_info["name"] = name.GetIdentifierName();
	if (!similar_bindings.empty()) {
		extra_info["candidates"] = absl::StrJoin(similar_bindings, ",", IdentifierNameFormatter());
	}
	if (from_clause) {
		return BinderException(
		    extra_info,
		    absl::StrCat("Referenced column \"", name.GetIdentifierName(), "\" not found in FROM clause!",
		                 StringUtil::CandidatesMessage(IdentifiersToStrings(similar_bindings), "Candidate bindings")));
	}
	return BinderException(extra_info, absl::StrCat("Referenced column \"", name.GetIdentifierName(),
	                                                "\" was not found because the FROM clause is missing"));
}

BinderException BinderException::NoMatchingFunction(const Identifier &catalog_name, const Identifier &schema_name,
                                                    const Identifier &name, const std::vector<LogicalType> &arguments,
                                                    const std::vector<std::pair<Identifier, LogicalType>> &named_arguments,
                                                    const std::vector<std::string> &candidates) {
	auto extra_info = Exception::InitializeExtraInfo("NO_MATCHING_FUNCTION", QueryLocation());
	// no matching function was found, throw an error
	std::string call_str = Function::CallToString(catalog_name, schema_name, name, arguments, named_arguments);
	extra_info["name"] = name.GetIdentifierName();
	if (!catalog_name.empty()) {
		extra_info["catalog"] = catalog_name.GetIdentifierName();
	}
	if (!schema_name.empty()) {
		extra_info["schema"] = schema_name.GetIdentifierName();
	}
	extra_info["call"] = call_str;
	if (!candidates.empty()) {
		extra_info["candidates"] = absl::StrJoin(candidates, ",");
	}
	return BinderException(
	    extra_info,
	    absl::StrCat("No function matches the given name and argument types '", call_str,
	                 "'. You might need to add explicit type casts.\n\tCandidate functions:\n",
	                 absl::StrJoin(candidates, "",
	                               [](std::string *out, const std::string &candidate) {
		                               absl::StrAppend(out, "\t", candidate, "\n");
	                               })));
}

BinderException BinderException::Unsupported(ParsedExpression &expr, const std::string &message) {
	auto extra_info = Exception::InitializeExtraInfo("UNSUPPORTED", expr.GetQueryLocation());
	return BinderException(extra_info, message);
}

BinderException BinderException::MissingPreparedStatement(const Identifier &name) {
	auto extra_info = Exception::InitializeExtraInfo("MISSING_ENTRY", QueryLocation());
	extra_info["name"] = name.GetIdentifierName();
	extra_info["type"] = "prepared statement";
	return BinderException(extra_info,
	                       absl::StrCat("prepared statement \"", name.GetIdentifierName(), "\" does not exist"));
}
} // namespace duckdb
