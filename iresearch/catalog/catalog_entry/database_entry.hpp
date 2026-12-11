#pragma once

#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_database_info.hpp"

namespace duckdb {

class DatabaseEntry : public InCatalogEntry {
public:
	static constexpr const CatalogType Type = CatalogType::DATABASE_ENTRY;
	static constexpr const char *Name = "database";

	DatabaseEntry(Catalog &catalog, CreateDatabaseInfo &info);

	const vector<DefaultAcl> &DefaultAcls() const {
		return default_acls;
	}
	const vector<DatabaseSetting> &Settings() const {
		return settings;
	}
	optional_ptr<const vector<string>> SettingsOf(idx_t role) const;
	const case_insensitive_map_t<Value> &Options() const {
		return options;
	}
	idx_t Tablespace() const {
		return tablespace;
	}
	int32_t ConnLimit() const {
		return conn_limit;
	}
	bool AllowConnections() const {
		return allow_connections;
	}

	unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;
	unique_ptr<CatalogEntry> AlterEntry(ClientContext &context, AlterInfo &info) override;
	unique_ptr<CreateInfo> GetInfo() const override;

private:
	vector<DefaultAcl> default_acls;
	vector<DatabaseSetting> settings;
	case_insensitive_map_t<Value> options;
	idx_t tablespace;
	int32_t conn_limit;
	bool allow_connections;
};

} // namespace duckdb
