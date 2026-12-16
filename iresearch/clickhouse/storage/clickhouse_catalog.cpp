#include "iresearch/duckdb.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/storage/database_size.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/planner/logical_operator.hpp"

#include <clickhouse/client.h>
#include <clickhouse/block.h>
#include <clickhouse/columns/string.h>
#include <clickhouse/columns/numeric.h>
#include <clickhouse/exceptions.h>

#include "iresearch/clickhouse/clickhouse_connection.hpp"
#include "iresearch/clickhouse/clickhouse_types.hpp"
#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/clickhouse/storage/clickhouse_schema_entry.hpp"
#include "iresearch/clickhouse/storage/clickhouse_table_entry.hpp"

namespace duckdb {

// The access-mode parameter is deliberately unused: access control is delegated to
// ClickHouse RBAC via the mapped remote user, not re-implemented client-side.
ClickHouseCatalog::ClickHouseCatalog(AttachedDatabase &db_p, const std::string &connection_string, AccessMode access_mode_p,
                                     ClientContext &context)
    : Catalog(db_p), params(ClickHouseConnectionParams::FromConnectionString(connection_string)),
      default_schema(params.database) {
	// After `params` is set: the pool's CreateNewConnection reads GetConnectionParams().
	connection_pool = std::make_shared<ClickHouseConnectionPool>(*this, context);
}

ClickHouseCatalog::~ClickHouseCatalog() = default;

void ClickHouseCatalog::Initialize(bool load_builtin) {
	(void)load_builtin;
}

optional_ptr<CatalogEntry> ClickHouseCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		// Replacing a database silently drops every table in it and ClickHouse has no
		// atomic OR REPLACE DATABASE -- require an explicit DROP instead.
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("CREATE OR REPLACE SCHEMA is not supported for ClickHouse; DROP it explicitly"));
	}
	auto connection = connection_pool->GetConnection();
	// Conflict handling delegated to ClickHouse: IF NOT EXISTS only when the statement
	// asked for it; a plain CREATE on an existing database is CH's own loud error.
	const auto sql =
	    absl::StrCat("CREATE DATABASE ", info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "",
	                 ClickHouseQuoteIdentifier(info.GetQualifiedName().Schema().GetIdentifierName()));
	try {
		connection->Execute(transaction.context, sql);
	} catch (const clickhouse::Error &e) {
		connection.Invalidate();
		ClickHouseConnection::ThrowError("creating database", sql, e);
	} catch (...) {
		// Socket-level failures (std::system_error) and exceptions thrown by
		// block callbacks are not clickhouse::Error; the connection may be
		// mid-stream either way, so never hand it back to the pool.
		connection.Invalidate();
		throw;
	}
	absl::MutexLock l(schema_lock);
	auto entry = schemas.find(info.GetQualifiedName().Schema().GetIdentifierName());
	if (entry == schemas.end()) {
		auto schema_entry =
		    std::make_unique<ClickHouseSchemaEntry>(*this, info, info.GetQualifiedName().Schema().GetIdentifierName());
		entry = schemas.emplace(info.GetQualifiedName().Schema().GetIdentifierName(), std::move(schema_entry)).first;
	}
	return entry->second.get();
}

void ClickHouseCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	auto connection = connection_pool->GetConnection();
	auto sql = absl::StrCat("DROP DATABASE IF EXISTS ",
	                        ClickHouseQuoteIdentifier(info.GetQualifiedName().Name().GetIdentifierName()));
	try {
		connection->Execute(context, sql);
	} catch (const clickhouse::Error &e) {
		connection.Invalidate();
		ClickHouseConnection::ThrowError("dropping database", sql, e);
	} catch (...) {
		// Socket-level failures (std::system_error) and exceptions thrown by
		// block callbacks are not clickhouse::Error; the connection may be
		// mid-stream either way, so never hand it back to the pool.
		connection.Invalidate();
		throw;
	}
	absl::MutexLock l(schema_lock);
	auto it = schemas.find(info.GetQualifiedName().Name().GetIdentifierName());
	if (it != schemas.end()) {
		// Retire (do not destroy) the entry: a concurrently-bound statement may
		// still hold a raw pointer into it or its (retired) table entries.
		retired_schemas.push_back(std::move(it->second));
		schemas.erase(it);
	}
}

void ClickHouseCatalog::ClearCache() {
	{
		absl::MutexLock guard(describe_cache_lock);
		describe_cache.clear();
	}
	absl::MutexLock l(schema_lock);
	for (auto &entry : schemas) {
		entry.second->ClearCache();
	}
}

std::unique_ptr<LogicalOperator> ClickHouseCatalog::BindCreateIndex(Binder &binder, CreateStatement &stmt,
                                                               TableCatalogEntry &table,
                                                               std::unique_ptr<LogicalOperator> plan) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("ClickHouse databases are read-only: CREATE INDEX not supported"));
}

void ClickHouseCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	auto connection = connection_pool->GetConnection();
	std::vector<std::string> schema_names;
	const std::string sql = "SELECT name FROM system.databases";
	try {
		connection->BeginSelect(context, sql);
		while (auto block = connection->NextBlock()) {
			if (block->GetColumnCount() == 0) {
				continue;
			}
			auto name_col = (*block)[0]->As<clickhouse::ColumnString>();
			if (!name_col) {
				continue;
			}
			for (idx_t row = 0; row < block->GetRowCount(); row++) {
				schema_names.emplace_back(name_col->At(row));
			}
		}
	} catch (const clickhouse::Error &e) {
		connection.Invalidate();
		ClickHouseConnection::ThrowError("listing databases", sql, e);
	} catch (...) {
		// Socket-level failures (std::system_error) and exceptions thrown by
		// block callbacks are not clickhouse::Error; the connection may be
		// mid-stream either way, so never hand it back to the pool.
		connection.Invalidate();
		throw;
	}
	for (auto &schema_name : schema_names) {
		absl::MutexLock l(schema_lock);
		auto entry = schemas.find(schema_name);
		if (entry == schemas.end()) {
			CreateSchemaInfo info;
			info.SetSchema(Identifier(schema_name));
			auto schema_entry = std::make_unique<ClickHouseSchemaEntry>(*this, info, schema_name);
			entry = schemas.emplace(schema_name, std::move(schema_entry)).first;
		}
		callback(*entry->second);
	}
}

optional_ptr<SchemaCatalogEntry> ClickHouseCatalog::LookupSchema(CatalogTransaction transaction,
                                                                 const EntryLookupInfo &schema_lookup,
                                                                 OnEntryNotFound if_not_found) {
	auto schema_name = schema_lookup.GetEntryName();
	auto connection = connection_pool->GetConnection();
	bool found = false;
	auto sql = absl::StrCat("SELECT name FROM system.databases WHERE name = ", ClickHouseStringLiteral(schema_name));
	try {
		connection->BeginSelect(transaction.context, sql);
		while (auto block = connection->NextBlock()) {
			if (block->GetRowCount() > 0) {
				found = true;
			}
		}
	} catch (const clickhouse::Error &e) {
		connection.Invalidate();
		ClickHouseConnection::ThrowError("probing database", sql, e);
	} catch (...) {
		// Socket-level failures (std::system_error) and exceptions thrown by
		// block callbacks are not clickhouse::Error; the connection may be
		// mid-stream either way, so never hand it back to the pool.
		connection.Invalidate();
		throw;
	}
	if (!found) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA), ERR_MSG("Schema with name \"", schema_name, "\" not found"));
	}
	absl::MutexLock l(schema_lock);
	auto entry = schemas.find(schema_name);
	if (entry == schemas.end()) {
		CreateSchemaInfo info;
		info.SetSchema(Identifier(schema_name));
		auto schema_entry = std::make_unique<ClickHouseSchemaEntry>(*this, info, schema_name);
		entry = schemas.emplace(schema_name, std::move(schema_entry)).first;
	}
	return entry->second.get();
}

DatabaseSize ClickHouseCatalog::GetDatabaseSize(ClientContext &context) {
	auto connection = connection_pool->GetConnection();
	auto sql = absl::StrCat("SELECT sum(bytes_on_disk) FROM system.parts WHERE database = ",
	                        ClickHouseStringLiteral(default_schema), " AND active");
	DatabaseSize size;
	try {
		connection->BeginSelect(context, sql);
		while (auto block = connection->NextBlock()) {
			if (block->GetColumnCount() == 0 || block->GetRowCount() == 0) {
				continue;
			}
			auto bytes_col = (*block)[0]->As<clickhouse::ColumnUInt64>();
			if (bytes_col) {
				size.bytes = bytes_col->At(0);
			}
		}
	} catch (const clickhouse::Error &e) {
		connection.Invalidate();
		ClickHouseConnection::ThrowError("reading database size", sql, e);
	} catch (...) {
		// Socket-level failures (std::system_error) and exceptions thrown by
		// block callbacks are not clickhouse::Error; the connection may be
		// mid-stream either way, so never hand it back to the pool.
		connection.Invalidate();
		throw;
	}
	return size;
}

bool ClickHouseCatalog::InMemory() {
	return false;
}

std::string ClickHouseCatalog::GetDBPath() {
	return absl::StrCat(params.host, ":", params.port, "/", params.database);
}

} // namespace duckdb
