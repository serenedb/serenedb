#include "iresearch/common/exception/catalog_exception.hpp"
#include "iresearch/common/query_location.hpp"
#include <string>
#include "iresearch/common/string_util.hpp"
#include "iresearch/catalog/entry_lookup_info.hpp"
#include "iresearch/planner/tableref/bound_at_clause.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

CatalogException::CatalogException(const std::string &msg) : Exception(ExceptionType::CATALOG, msg) {
}

CatalogException::CatalogException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, const std::string &msg)
    : Exception(extra_info, ExceptionType::CATALOG, msg) {
}

CatalogException CatalogException::MissingEntry(const EntryLookupInfo &lookup_info, std::string_view suggestion) {
	auto type = lookup_info.GetCatalogType();
	auto context = lookup_info.GetErrorContext();
	auto &name = lookup_info.GetEntryName();
	auto at_clause = lookup_info.GetAtClause();

	std::string version_info;
	if (at_clause) {
		version_info = absl::StrCat(" at ", absl::AsciiStrToLower(at_clause->Unit().GetIdentifierName()), " ",
		                            at_clause->GetValue().ToString());
	}

	auto extra_info = Exception::InitializeExtraInfo("MISSING_ENTRY", context.query_location);

	extra_info["name"] = name;
	extra_info["type"] = CatalogTypeToString(type);
	const bool has_suggestion = !suggestion.empty();
	if (has_suggestion) {
		extra_info["candidates"] = suggestion;
	}
	return CatalogException(extra_info, absl::StrCat(CatalogTypeToString(type), " with name ", name, " does not exist",
	                                                 version_info, "!", has_suggestion ? "\nDid you mean \"" : "",
	                                                 suggestion, has_suggestion ? "\"?" : ""));
}

CatalogException CatalogException::MissingEntry(CatalogType type, const Identifier &name, std::string_view suggestion,
                                                QueryErrorContext context) {
	EntryLookupInfo lookup_info(type, QualifiedName(name), context);
	return MissingEntry(lookup_info, suggestion);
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

CatalogException CatalogException::EntryAlreadyExists(CatalogType type, const Identifier &name,
                                                      QueryErrorContext context) {
	auto extra_info = Exception::InitializeExtraInfo("ENTRY_ALREADY_EXISTS", QueryLocation());
	extra_info["name"] = name.GetIdentifierName();
	extra_info["type"] = CatalogTypeToString(type);
	return CatalogException(extra_info, absl::StrCat(CatalogTypeToString(type), " with name \"",
	                                                 name.GetIdentifierName(), "\" already exists!"));
}

CatalogException CatalogException::MissingObject(CatalogType type, const Identifier &name) {
	auto extra_info = Exception::InitializeExtraInfo("MISSING_ENTRY", QueryLocation());
	extra_info["name"] = name.GetIdentifierName();
	extra_info["type"] = CatalogTypeToString(type);
	return CatalogException(
	    extra_info, absl::StrCat(CatalogTypeToNoun(type), " \"", name.GetIdentifierName(), "\" does not exist"));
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
