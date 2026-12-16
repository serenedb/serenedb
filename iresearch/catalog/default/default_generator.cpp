#include "iresearch/catalog/default/default_generator.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_transaction.hpp"
#include "iresearch/common/string_format.hpp"
#include "iresearch/main/config.hpp"

namespace duckdb {

DefaultGenerator::DefaultGenerator(Catalog &catalog) : catalog(catalog), created_all_entries(false) {
}
DefaultGenerator::~DefaultGenerator() {
}

std::unique_ptr<CatalogEntry> DefaultGenerator::CreateDefaultEntry(ClientContext &context, const Identifier &entry_name) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("CreateDefaultEntry with ClientContext called but not supported in this generator"));
}

std::unique_ptr<CatalogEntry> DefaultGenerator::CreateDefaultEntry(CatalogTransaction transaction,
                                                              const Identifier &entry_name) {
	if (!transaction.context) {
		// no context - cannot create default entry
		return nullptr;
	}
	return CreateDefaultEntry(*transaction.context, entry_name);
}

bool DefaultGenerator::ServesDefaults(const Identifier &schema, const Identifier &defaults) const {
	if (schema == defaults) {
		return true;
	}
	auto default_schema = catalog.GetDefaultSchema();
	return defaults == DEFAULT_SCHEMA && default_schema && schema == *default_schema;
}

std::string DefaultGenerator::SystemObjectSQL(const char *sql, const char *const references[]) const {
	auto &config = DBConfig::GetConfig(catalog.GetDatabase());
	std::vector<std::string> names;
	for (idx_t index = 0; references[index]; index++) {
		names.push_back(config.SystemObjectName(references[index]));
	}
	std::vector<FormatArgument> arguments;
	for (auto &name : names) {
		arguments.emplace_back(std::string_view(name));
	}
	return StringFormat::Printf(sql, arguments);
}

} // namespace duckdb
