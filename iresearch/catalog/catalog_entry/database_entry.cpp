#include "iresearch/catalog/catalog_entry/database_entry.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

DatabaseEntry::DatabaseEntry(Catalog &catalog, CreateDatabaseInfo &info)
    : InCatalogEntry(CatalogType::DATABASE_ENTRY, catalog, info.GetQualifiedName().Name(), info.oid),
      default_acls(std::move(info.permissions.defaults)), settings(std::move(info.settings)), options(info.options),
      tablespace(info.tablespace_oid), conn_limit(info.connection_limit), allow_connections(info.allow_connections) {
	auto &oids = catalog.GetDatabase().GetDatabaseManager();
	for (auto &row : default_acls) {
		row.oid = row.oid ? oids.ClaimOid(row.oid) : oids.NextOid();
	}
	comment = info.comment;
	tags = info.tags;
	dependencies = info.dependencies;
	permissions = info.permissions;
}

optional_ptr<const std::vector<std::string>> DatabaseEntry::SettingsOf(idx_t role) const {
	for (auto &setting : settings) {
		if (setting.role == role) {
			return &setting.config;
		}
	}
	return nullptr;
}

std::unique_ptr<CreateInfo> DatabaseEntry::GetInfo() const {
	auto info = std::make_unique<CreateDatabaseInfo>();
	info->SetName(name);
	info->oid = oid;
	info->permissions = permissions;
	info->permissions.defaults = default_acls;
	info->comment = comment;
	info->tags = tags;
	info->options = options;
	info->settings = settings;
	info->tablespace_oid = tablespace;
	info->dependencies = dependencies;
	info->connection_limit = conn_limit;
	info->allow_connections = allow_connections;
	return std::move(info);
}

std::unique_ptr<CatalogEntry> DatabaseEntry::Copy(ClientContext &context) const {
	auto info = GetInfo();
	return std::make_unique<DatabaseEntry>(catalog, info->Cast<CreateDatabaseInfo>());
}

std::unique_ptr<CatalogEntry> DatabaseEntry::AlterEntry(ClientContext &context, AlterInfo &info) {
	if (info.type == AlterType::ALTER_PERMISSIONS) {
		auto next = GetInfo();
		info.Cast<AlterPermissionsInfo>().ApplyToDatabase(next->permissions);
		return std::make_unique<DatabaseEntry>(catalog, next->Cast<CreateDatabaseInfo>());
	}
	if (info.type != AlterType::ALTER_DATABASE_SETTINGS) {
		return InCatalogEntry::AlterEntry(context, info);
	}
	auto &alter = info.Cast<AlterDatabaseSettingsInfo>();
	auto copy = GetInfo();
	auto &next = copy->Cast<CreateDatabaseInfo>();
	if (alter.set_connection_limit) {
		next.connection_limit = alter.connection_limit;
	}
	if (alter.set_allow_connections) {
		next.allow_connections = alter.allow_connections;
	}
	auto row =
	    absl::c_find_if(next.settings, [&](const DatabaseSetting &setting) { return setting.role == alter.role_id; });
	if (row == next.settings.end() && !alter.set_config.empty()) {
		row = next.settings.insert(row, DatabaseSetting {alter.role_id, {}});
	}
	if (row != next.settings.end()) {
		Settings::ApplyConfigChange(row->config, alter.set_config, alter.reset_config, alter.reset_all_config);
		if (row->config.empty()) {
			next.settings.erase(row);
		}
	}
	return std::make_unique<DatabaseEntry>(catalog, next);
}

} // namespace duckdb
