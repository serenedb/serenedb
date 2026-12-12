#include "iresearch/common/enums/statement_type.hpp"

#include <absl/strings/strip.h>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

// LCOV_EXCL_START
std::string_view StatementTypeToString(StatementType type) {
	if (type == StatementType::ENUM_SIZE) {
		return "INVALID";
	}
	return absl::StripSuffix(magic_enum::enum_name(type), "_STATEMENT");
}

// LCOV_EXCL_STOP

void StatementProperties::RegisterDBRead(Catalog &catalog, ClientContext &context) {
	auto catalog_identity = CatalogIdentity {catalog.GetOid(), catalog.GetCatalogVersion(context)};
	D_ASSERT(read_databases.count(catalog.GetName()) == 0 || read_databases[catalog.GetName()] == catalog_identity);
	read_databases[catalog.GetName()] = catalog_identity;
}

void StatementProperties::RegisterDataRead(const CatalogEntry &entry, ClientContext &context, TableIndex table_index) {
	if (const auto version = entry.GetDataVersion(context); version.IsValid()) {
		data_reads.push_back({.entry = &entry, .version = version.GetIndex(), .table_index = table_index});
	}
}

void StatementProperties::RegisterDBModify(Catalog &catalog, ClientContext &context,
                                           DatabaseModificationType modification) {
	auto catalog_identity = CatalogIdentity {catalog.GetOid(), catalog.GetCatalogVersion(context)};
	auto entry = modified_databases.insert(make_pair(catalog.GetName(), ModificationInfo()));
	if (entry.second) {
		// new entry - set the identity
		entry.first->second.identity = catalog_identity;
	} else {
		// existing entry - verify this has the same identity
		D_ASSERT(entry.first->second.identity == catalog_identity);
	}
	entry.first->second.modifications |= modification;
}

} // namespace duckdb
