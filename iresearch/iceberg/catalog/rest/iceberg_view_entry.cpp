#include "iresearch/iceberg/catalog/rest/iceberg_view_entry.hpp"
#include "iresearch/catalog/catalog_transaction.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"

namespace duckdb {

UnsupportedIcebergViewEntry::UnsupportedIcebergViewEntry(Catalog &catalog, SchemaCatalogEntry &schema,
                                                         CreateViewInfo &info, std::string reason)
    : ViewCatalogEntry(catalog, schema, info), reason(std::move(reason)) {
}

const SelectStatement &UnsupportedIcebergViewEntry::GetQuery() {
	throw BinderException("Cannot query Iceberg view %s: %s", name, reason);
}

void UnsupportedIcebergViewEntry::BindView(ClientContext &context) {
	GetQuery();
}

std::unique_ptr<CreateInfo> UnsupportedIcebergViewEntry::GetInfo() const {
	auto info = std::make_unique<CreateViewInfo>(GetQualifiedName(name));
	info->sql = sql;
	info->aliases = aliases;
	return std::move(info);
}

std::string UnsupportedIcebergViewEntry::ToSQL(CatalogTransaction transaction) const {
	return sql;
}

std::unique_ptr<CatalogEntry> UnsupportedIcebergViewEntry::Copy(ClientContext &context) const {
	auto info = GetInfo();
	return std::make_unique<UnsupportedIcebergViewEntry>(catalog, ParentSchema(context), info->Cast<CreateViewInfo>(), reason);
}

} // namespace duckdb
