#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/common/exception/catalog_exception.hpp"

namespace duckdb {

CreateSchemaInfo::CreateSchemaInfo() : CreateInfo(CatalogType::SCHEMA_ENTRY) {
}

const Identifier &CreateSchemaInfo::SchemaName() const {
	// the new schema is stored in the Schema() slot (the element before the empty trailing name)
	return GetQualifiedName().Schema();
}

const Identifier &CreateSchemaInfo::SchemaCatalog() const {
	// the catalog is the leading component once the path carries [catalog, schema, <empty name>]
	return GetQualifiedName().Catalog();
}

std::vector<Identifier> CreateSchemaInfo::ParentSchemas() const {
	auto &path = GetQualifiedName().Path();
	std::vector<Identifier> result;
	// everything between the catalog and the new schema is a parent schema (the last two slots are
	// the new schema and the empty trailing name)
	for (idx_t i = 1; i + 2 < path.size(); i++) {
		result.push_back(path[i]);
	}
	return result;
}

bool CreateSchemaInfo::IsNested() const {
	return GetQualifiedName().Path().size() > 3;
}

std::unique_ptr<CreateInfo> CreateSchemaInfo::Copy() const {
	auto result = std::make_unique<CreateSchemaInfo>();
	CopyProperties(*result);
	for (auto &option : options) {
		result->options.emplace(option.first, option.second->Copy());
	}
	result->authorization = authorization;
	return std::move(result);
}

std::string CreateSchemaInfo::ToString() const {
	const auto parent = SchemaName().empty() ? std::string() : GetQualifiedName().Parent().ToString();
	const bool has_authorization = !authorization.empty();
	const bool has_options = !options.empty();
	auto options_sql = absl::StrJoin(options, ", ", [](std::string *out, const auto &entry) {
		absl::StrAppend(out, SQLString::ToString(entry.first), "=", entry.second->ToString());
	});
	return absl::StrCat(on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? "CREATE OR REPLACE " : "CREATE ",
	                    temporary ? "TEMPORARY " : "",
	                    on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "SCHEMA IF NOT EXISTS " : "SCHEMA ",
	                    parent,
	                    !has_authorization ? ""
	                    : parent.empty()   ? "AUTHORIZATION "
	                                       : " AUTHORIZATION ",
	                    has_authorization ? authorization.ToString() : std::string(), has_options ? " WITH (" : "",
	                    options_sql, has_options ? ")" : "",
	                    on_conflict == OnCreateConflict::ALTER_ON_CONFLICT ? " ON CONFLICT INSERT OR REPLACE;" : ";");
}

} // namespace duckdb
