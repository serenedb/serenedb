#include "iresearch/catalog/entry_lookup_info.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/planner/tableref/bound_at_clause.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

EntryLookupInfo::EntryLookupInfo(CatalogType catalog_type_p, QualifiedName name_p, QueryErrorContext error_context_p)
    : catalog_type(catalog_type_p), name(std::move(name_p)), error_context(error_context_p) {
}

EntryLookupInfo::EntryLookupInfo(CatalogType catalog_type_p, QualifiedName name_p,
                                 optional_ptr<BoundAtClause> at_clause_p, QueryErrorContext error_context_p)
    : catalog_type(catalog_type_p), name(std::move(name_p)), at_clause(at_clause_p), error_context(error_context_p) {
}

EntryLookupInfo::EntryLookupInfo(const EntryLookupInfo &parent, QualifiedName name_p)
    : EntryLookupInfo(parent, std::move(name_p), parent.argument_count) {
}

EntryLookupInfo::EntryLookupInfo(const EntryLookupInfo &parent, QualifiedName name_p, idx_t argument_count_p)
    : catalog_type(parent.catalog_type), name(std::move(name_p)), at_clause(parent.at_clause),
      error_context(parent.error_context), argument_count(argument_count_p) {
}

EntryLookupInfo::EntryLookupInfo(const EntryLookupInfo &parent, optional_ptr<BoundAtClause> at_clause)
    : EntryLookupInfo(parent.catalog_type, parent.name, parent.at_clause ? parent.at_clause : at_clause,
                      parent.error_context) {
	argument_count = parent.argument_count;
}

EntryLookupInfo EntryLookupInfo::SchemaLookup(const EntryLookupInfo &parent, std::vector<Identifier> schema_path) {
	return EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName::FromPath(std::move(schema_path)), parent.at_clause,
	                       parent.error_context);
}

CatalogType EntryLookupInfo::GetCatalogType() const {
	return catalog_type;
}

const QualifiedName &EntryLookupInfo::GetQualifiedName() const {
	return name;
}

const Identifier &EntryLookupInfo::GetEntryIdentifier() const {
	return name.Name();
}

const std::string &EntryLookupInfo::GetEntryName() const {
	return name.Name().GetIdentifierName();
}

const Identifier &EntryLookupInfo::GetCatalog() const {
	return name.Catalog();
}

const Identifier &EntryLookupInfo::GetSchema() const {
	return name.Schema();
}

const QueryErrorContext &EntryLookupInfo::GetErrorContext() const {
	return error_context;
}

const optional_ptr<BoundAtClause> EntryLookupInfo::GetAtClause() const {
	return at_clause;
}

idx_t EntryLookupInfo::GetArgumentCount() const {
	return argument_count;
}

irs::pg::SqlErrorData MissingEntryError(const EntryLookupInfo &lookup_info, std::string_view suggestion) {
	auto type = lookup_info.GetCatalogType();
	auto at_clause = lookup_info.GetAtClause();
	const bool has_suggestion = !suggestion.empty();
	return SQL_ERROR_DATA(
	    ERR_CODE(CatalogTypeUndefinedCode(type)),
	    ERR_MSG(CatalogTypeToString(type), " with name ", lookup_info.GetEntryName(), " does not exist",
	            at_clause ? " at " : "",
	            at_clause ? absl::AsciiStrToLower(at_clause->Unit().GetIdentifierName()) : std::string(),
	            at_clause ? " " : "",
	            at_clause ? at_clause->GetValue().ToString() : std::string(), "!",
	            has_suggestion ? "\nDid you mean \"" : "", suggestion, has_suggestion ? "\"?" : ""),
	    CURSOR_POS(lookup_info.GetErrorContext().query_location));
}

irs::pg::SqlErrorData MissingObjectError(CatalogType type, const Identifier &name) {
	return SQL_ERROR_DATA(ERR_CODE(CatalogTypeUndefinedCode(type)),
	                      ERR_MSG(CatalogTypeToNoun(type), " \"", name.GetIdentifierName(), "\" does not exist"));
}

irs::pg::SqlErrorData EntryAlreadyExistsError(CatalogType type, const Identifier &name) {
	return SQL_ERROR_DATA(
	    ERR_CODE(CatalogTypeDuplicateCode(type)),
	    ERR_MSG(CatalogTypeToString(type), " with name \"", name.GetIdentifierName(), "\" already exists!"));
}

} // namespace duckdb
