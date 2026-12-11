#include "iresearch/common/exception/catalog_exception.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/to_string.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/catalog/entry_lookup_info.hpp"
#include "iresearch/planner/tableref/bound_at_clause.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

CatalogException::CatalogException(const string &msg) : Exception(ExceptionType::CATALOG, msg) {
}

CatalogException::CatalogException(const unordered_map<string, string> &extra_info, const string &msg)
    : Exception(extra_info, ExceptionType::CATALOG, msg) {
}

CatalogException CatalogException::MissingEntry(const EntryLookupInfo &lookup_info, const string &suggestion) {
	auto type = lookup_info.GetCatalogType();
	auto context = lookup_info.GetErrorContext();
	auto &name = lookup_info.GetEntryName();
	auto at_clause = lookup_info.GetAtClause();

	string version_info;
	if (at_clause) {
		version_info = absl::StrCat(" at ", StringUtil::Lower(at_clause->Unit().GetIdentifierName()), " ",
		                            at_clause->GetValue().ToString());
	}

	auto extra_info = Exception::InitializeExtraInfo("MISSING_ENTRY", context.query_location);

	extra_info["name"] = name;
	extra_info["type"] = CatalogTypeToString(type);
	if (!suggestion.empty()) {
		extra_info["candidates"] = suggestion;
	}
	const bool has_suggestion = !suggestion.empty();
	return CatalogException(extra_info, absl::StrCat(CatalogTypeToString(type), " with name ", name, " does not exist",
	                                                 version_info, "!", has_suggestion ? "\nDid you mean \"" : "",
	                                                 suggestion, has_suggestion ? "\"?" : ""));
}

CatalogException CatalogException::MissingEntry(CatalogType type, const Identifier &name, const string &suggestion,
                                                QueryErrorContext context) {
	EntryLookupInfo lookup_info(type, QualifiedName(name), context);
	return MissingEntry(lookup_info, suggestion);
}

CatalogException CatalogException::MissingEntry(const string &type, const Identifier &name,
                                                const vector<Identifier> &suggestions, QueryErrorContext context) {
	auto extra_info = Exception::InitializeExtraInfo("MISSING_ENTRY", context.query_location);
	extra_info["error_subtype"] = "MISSING_ENTRY";
	extra_info["name"] = name.GetIdentifierName();
	extra_info["type"] = type;
	if (suggestions.empty()) {
		return CatalogException(extra_info, absl::StrCat("unrecognized ", type, " ", name.GetIdentifierName()));
	}
	extra_info["candidates"] = absl::StrJoin(suggestions, ", ", [](string *out, const Identifier &suggestion) {
		out->append(suggestion.GetIdentifierName());
	});
	return CatalogException(
	    extra_info,
	    absl::StrCat("unrecognized ", type, " ", name.GetIdentifierName(), "\n",
	                 StringUtil::CandidatesErrorMessage(IdentifiersToStrings(suggestions), name.GetIdentifierName(),
	                                                    "Did you mean")));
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
