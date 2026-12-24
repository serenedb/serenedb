#include "iresearch/common/exception/catalog_exception.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include <string>
#include "iresearch/common/string_util.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

CatalogException::CatalogException(const std::string &msg) : Exception(ExceptionType::CATALOG, msg) {
}

CatalogException::CatalogException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, const std::string &msg)
    : Exception(extra_info, ExceptionType::CATALOG, msg) {
}

CatalogException CatalogException::MissingEntry(std::string_view type, const Identifier &name,
                                                const std::vector<Identifier> &suggestions, QueryErrorContext context) {
	auto extra_info = Exception::InitializeExtraInfo("MISSING_ENTRY", context.query_location);
	extra_info["error_subtype"] = "MISSING_ENTRY";
	extra_info["name"] = name.GetIdentifierName();
	extra_info["type"] = type;
	const bool has_suggestions = !suggestions.empty();
	if (has_suggestions) {
		extra_info["candidates"] = absl::StrJoin(suggestions, ", ", IdentifierNameFormatter());
	}
	return CatalogException(
	    extra_info,
	    absl::StrCat("unrecognized ", type, " ", SQLQuotedIdentifier::ToString(name), has_suggestions ? "\n" : "",
	                 has_suggestions ? StringUtil::CandidatesErrorMessage(IdentifiersToStrings(suggestions),
	                                                                      name.GetIdentifierName(), "Did you mean")
	                                 : std::string()));
}

CatalogException CatalogException::MissingPreparedStatement(const Identifier &name) {
	auto extra_info = Exception::InitializeExtraInfo("MISSING_ENTRY", QueryLocation());
	extra_info["name"] = name.GetIdentifierName();
	extra_info["type"] = "prepared statement";
	return CatalogException(extra_info,
	                        absl::StrCat("prepared statement \"", name.GetIdentifierName(), "\" does not exist"));
}

CatalogException CatalogException::DuplicatePreparedStatement(const Identifier &name) {
	auto extra_info = Exception::InitializeExtraInfo("ENTRY_ALREADY_EXISTS", QueryLocation());
	extra_info["name"] = name.GetIdentifierName();
	extra_info["type"] = "prepared statement";
	return CatalogException(extra_info,
	                        absl::StrCat("prepared statement \"", name.GetIdentifierName(), "\" already exists"));
}

} // namespace duckdb
