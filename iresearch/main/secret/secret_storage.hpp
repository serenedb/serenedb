//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/secret/secret_storage.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/identifier.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/on_create_conflict.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {

class BaseSecret;
class Catalog;
struct CatalogTransaction;
class DatabaseInstance;
struct SecretMatch;
struct SecretEntry;
class SecretManager;

//! Base class for SecretStorage API
class SecretStorage {
	friend class SecretManager;

public:
	explicit SecretStorage(const std::string &name, const int64_t tie_break_offset)
	    : storage_name(name), tie_break_offset(tie_break_offset), persistent(false) {};
	virtual ~SecretStorage() = default;

	//! Default storage backend offsets. Lower offsets win tie-breaks (equal path-match score), so the connection-scoped
	//! storage is preferred over the global ones when a connection secret and a global secret match equally well.
	static const int64_t TRANSACTION_STORAGE_OFFSET = 0;
	static const int64_t CONNECTION_STORAGE_OFFSET = 5;
	static const int64_t TEMPORARY_STORAGE_OFFSET = 10;
	static const int64_t LOCAL_FILE_STORAGE_OFFSET = 20;

public:
	//! SecretStorage API

	//! Get the storage name (e.g. local_file, :memory:)
	virtual std::string &GetName() {
		return storage_name;
	};

	//! Store a secret
	virtual std::unique_ptr<SecretEntry> StoreSecret(std::unique_ptr<const BaseSecret> secret, OnCreateConflict on_conflict,
	                                            optional_ptr<CatalogTransaction> transaction = nullptr) = 0;
	//! Get all secrets
	virtual std::vector<SecretEntry> AllSecrets(optional_ptr<CatalogTransaction> transaction = nullptr) = 0;
	//! Drop secret by name
	virtual void DropSecretByName(const Identifier &name, OnEntryNotFound on_entry_not_found,
	                              optional_ptr<CatalogTransaction> transaction = nullptr) = 0;
	//! Get best match
	virtual SecretMatch LookupSecret(const std::string &path, const std::string &type,
	                                 optional_ptr<CatalogTransaction> transaction = nullptr) = 0;
	//! Get a secret by name
	virtual std::unique_ptr<SecretEntry> GetSecretByName(const std::string &name,
	                                                optional_ptr<CatalogTransaction> transaction = nullptr) = 0;

	//! Returns include_in_lookups, used to create secret storage
	virtual bool IncludeInLookups() {
		return true;
	}

	virtual bool Persistent() const {
		return persistent;
	}

protected:
	//! Helper function to select the best matching secret within a storage. Tie-breaks within a storage are broken
	//! by secret name by default.
	static SecretMatch SelectBestMatch(SecretEntry &secret_entry, const std::string &path, int64_t offset,
	                                   SecretMatch &current_best);

	//! Name of the storage backend (e.g. temporary, file, etc)
	std::string storage_name;
	//! Offset associated to this storage for tie-breaking secrets between storages
	const int64_t tie_break_offset;
	//! Whether entries in this storage will survive duckdb reboots
	bool persistent;
};

//! In-memory secret storage owned by a single transaction
class TransactionSecretStorage : public SecretStorage {
public:
	explicit TransactionSecretStorage(const std::string &name_p);
	~TransactionSecretStorage() override;

public:
	std::unique_ptr<SecretEntry> StoreSecret(std::unique_ptr<const BaseSecret> secret, OnCreateConflict on_conflict,
	                                    optional_ptr<CatalogTransaction> transaction = nullptr) override;
	std::vector<SecretEntry> AllSecrets(optional_ptr<CatalogTransaction> transaction = nullptr) override;
	void DropSecretByName(const Identifier &name, OnEntryNotFound on_entry_not_found,
	                      optional_ptr<CatalogTransaction> transaction = nullptr) override;
	SecretMatch LookupSecret(const std::string &path, const std::string &type,
	                         optional_ptr<CatalogTransaction> transaction = nullptr) override;
	std::unique_ptr<SecretEntry> GetSecretByName(const std::string &name,
	                                        optional_ptr<CatalogTransaction> transaction = nullptr) override;

private:
	absl::Mutex lock;
	identifier_map_t<std::unique_ptr<SecretEntry>> secrets;
};

//! Wrapper struct around a SecretEntry to allow storing it
struct SecretCatalogEntry : public InCatalogEntry {
public:
	SecretCatalogEntry(std::unique_ptr<const BaseSecret> secret_p, Catalog &catalog);

	//! The secret to store in a catalog
	std::unique_ptr<SecretEntry> secret;
};

//! A secret storage whose secrets are scoped to the calling connection. It is registered once on the SecretManager but
//! presents a per-ClientContext view: every operation reads the connection out of the passed CatalogTransaction and
//! works only on that connection's secrets, which live in a state object on the connection's RegisteredStateManager.
//! That gives automatic, crash-robust cleanup (the secrets die with the ClientContext) and full isolation between
//! connections. A context-less lookup (e.g. a system/background call) simply returns no match, so it never leaks
//! across connections and never resolves where there is no connection to attribute the request to.
//! The container keeps the pre-image of every secret the active transaction touched, so a CREATE or DROP inside an
//! aborted transaction is undone, like in the global storages.
class ConnectionSecretStorage : public SecretStorage {
public:
	explicit ConnectionSecretStorage(const std::string &name_p) : SecretStorage(name_p, CONNECTION_STORAGE_OFFSET) {
		// persistent stays false (base default): these secrets are connection-lifetime only.
	}

public:
	std::unique_ptr<SecretEntry> StoreSecret(std::unique_ptr<const BaseSecret> secret, OnCreateConflict on_conflict,
	                                    optional_ptr<CatalogTransaction> transaction = nullptr) override;
	std::vector<SecretEntry> AllSecrets(optional_ptr<CatalogTransaction> transaction = nullptr) override;
	void DropSecretByName(const Identifier &name, OnEntryNotFound on_entry_not_found,
	                      optional_ptr<CatalogTransaction> transaction = nullptr) override;
	SecretMatch LookupSecret(const std::string &path, const std::string &type,
	                         optional_ptr<CatalogTransaction> transaction = nullptr) override;
	std::unique_ptr<SecretEntry> GetSecretByName(const std::string &name,
	                                        optional_ptr<CatalogTransaction> transaction = nullptr) override;
};

} // namespace duckdb
