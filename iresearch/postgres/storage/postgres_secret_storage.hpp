//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_secret_storage.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/secret/secret_storage.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/postgres/storage/postgres_connection_pool.hpp"

namespace duckdb {

class PostgresCatalog;

struct SecretStorageTable {
	static std::string default_name;

	std::string name;
	bool specified_explicitly;

	SecretStorageTable(std::string name_p, bool specified_explicitly_p);
	bool Exists(PostgresConnection &connection);
	std::string Create(PostgresConnection &connection, int &error_code);
	bool DisabledByUser();
};

class PostgresSecretStorage : public SecretStorage {
public:
	PostgresSecretStorage(const std::string &storage_name, std::string attached_database_name_p, std::string secrets_table_name_p);
	~PostgresSecretStorage() override;

	bool IncludeInLookups() override {
		return true;
	}

	static int64_t GetNextTieBreakOffset();

	// SecretStorage API
	std::unique_ptr<SecretEntry> StoreSecret(std::unique_ptr<const BaseSecret> secret, OnCreateConflict on_conflict,
	                                    optional_ptr<CatalogTransaction> transaction = nullptr) override;
	std::vector<SecretEntry> AllSecrets(optional_ptr<CatalogTransaction> transaction = nullptr) override;
	void DropSecretByName(const Identifier &name, OnEntryNotFound on_entry_not_found,
	                      optional_ptr<CatalogTransaction> transaction = nullptr) override;
	SecretMatch LookupSecret(const std::string &path, const std::string &type,
	                         optional_ptr<CatalogTransaction> transaction = nullptr) override;
	std::unique_ptr<SecretEntry> GetSecretByName(const std::string &name,
	                                        optional_ptr<CatalogTransaction> transaction = nullptr) override;

	static std::string GetSecretStorageName(PostgresCatalog &catalog);

private:
	std::string SerializeSecret(const BaseSecret &secret);
	std::unique_ptr<const BaseSecret> DeserializeSecret(PostgresCatalog &postgres_catalog, const std::string &hex_string,
	                                               const std::string &secret_name);
	optional_ptr<PostgresCatalog> GetPostgresCatalog(ClientContext &context);

	std::string attached_database_name;
	std::string secrets_table_name;

	static std::atomic<int64_t> next_tie_break_offset;
};

} // namespace duckdb
