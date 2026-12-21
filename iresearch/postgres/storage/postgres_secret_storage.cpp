#include "iresearch/postgres/storage/postgres_secret_storage.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/substitute.h>

#include <string_view>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/main/secret/secret.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/serializer/binary_serializer.hpp"
#include "iresearch/common/serializer/binary_deserializer.hpp"
#include "iresearch/common/serializer/memory_stream.hpp"
#include <atomic>

namespace duckdb {

std::string SecretStorageTable::default_name = "duckdb_secrets";

SecretStorageTable::SecretStorageTable(std::string name_p, bool specified_explicitly_p)
    : name(specified_explicitly_p ? std::move(name_p) : default_name), specified_explicitly(specified_explicitly_p) {
}

bool SecretStorageTable::Exists(PostgresConnection &connection) {
	if (name.empty()) {
		return false;
	}

	// Check whether the table exists, 'to_regclass' should require the least priviliges
	{
		std::string query = absl::StrCat("SELECT to_regclass('", name, "')");
		std::string err_msg;
		auto res = connection.TryQuery(nullptr, query, &err_msg);
		if (err_msg.empty()) {
			return !res->IsNull(0, 0);
		}
	}

	// 'to_regclass()' has returned an error, either the name is invalid
	// or we are talking with a Postgres-lookalike that does not have 'to_regclass()',
	// lets try the SQL standard way instead
	{
		std::string query = absl::Substitute(R"(SELECT EXISTS (
			SELECT 1
			FROM information_schema.tables
			WHERE table_schema = 
				CASE WHEN '$0' LIKE '%.%'
				THEN split_part('$0', '.', 1)
				ELSE 'public'
				END
			AND table_name = 
				CASE
				WHEN '$0' LIKE '%.%'
				THEN split_part('$0', '.', 2)
				ELSE '$0'
				END
	))",
		                                name);
		std::string err_msg;
		auto res = connection.TryQuery(nullptr, query, &err_msg);
		if (!err_msg.empty()) {
			// Information schema query also errored, giving up
			return false;
		}
		return res->GetBool(0, 0);
	}
}

std::string SecretStorageTable::Create(PostgresConnection &connection, int &error_code) {
	// Create the table to store secrets, 'IF NOT EXISTS' added due to the race on the
	// existence pre-check in PostgresCatalog::Initialize
	std::string create_table_query = absl::StrCat(R"(
		CREATE TABLE IF NOT EXISTS )",
	                                         name, R"( (
			secret_name VARCHAR PRIMARY KEY,
			secret_type VARCHAR NOT NULL,
			serialized_secret BYTEA NOT NULL
		)
	)");
	std::string err_msg;
	connection.TryQuery(nullptr, create_table_query, &err_msg, PostgresParameters(), 0, &error_code);
	return err_msg;
}

bool SecretStorageTable::DisabledByUser() {
	return specified_explicitly && name.empty();
}

// Initialize static counter starting at 25
std::atomic<int64_t> PostgresSecretStorage::next_tie_break_offset(25);

int64_t PostgresSecretStorage::GetNextTieBreakOffset() {
	return next_tie_break_offset.fetch_add(1, std::memory_order_acq_rel);
}

PostgresSecretStorage::PostgresSecretStorage(const std::string &storage_name, std::string attached_database_name_p,
                                             std::string secrets_table_name_p)
    : SecretStorage(storage_name, GetNextTieBreakOffset()), attached_database_name(std::move(attached_database_name_p)),
      secrets_table_name(std::move(secrets_table_name_p)) {
	persistent = true;
}

PostgresSecretStorage::~PostgresSecretStorage() {
}

optional_ptr<PostgresCatalog> PostgresSecretStorage::GetPostgresCatalog(ClientContext &context) {
	auto &db_manager = DatabaseManager::Get(context);
	auto attached_db = db_manager.GetDatabase(context, Identifier(attached_database_name));
	if (!attached_db) {
		return nullptr;
	}
	auto &catalog = attached_db->GetCatalog();
	if (catalog.GetCatalogType() != "postgres") {
		return nullptr;
	}
	return &catalog.Cast<PostgresCatalog>();
}

std::unique_ptr<const BaseSecret> PostgresSecretStorage::DeserializeSecret(PostgresCatalog &postgres_catalog,
                                                                      const std::string &hex_string_ref,
                                                                      const std::string &secret_name) {
	// Parse the hex string (format: \x followed by hex digits)
	if (hex_string_ref.size() < 2 || hex_string_ref[0] != '\\' || hex_string_ref[1] != 'x') {
		return nullptr;
	}

	auto hex_data = hex_string_ref.c_str() + 2;
	auto hex_size = hex_string_ref.size() - 2;

	// Convert hex to binary
	std::vector<uint8_t> binary_data;
	binary_data.reserve(hex_size / 2);

	for (idx_t i = 0; i < hex_size; i += 2) {
		uint8_t byte = 0;
		for (idx_t j = 0; j < 2; j++) {
			byte <<= 4;
			char c = hex_data[i + j];
			if (c >= '0' && c <= '9') {
				byte |= (c - '0');
			} else if (c >= 'a' && c <= 'f') {
				byte |= (c - 'a' + 10);
			} else if (c >= 'A' && c <= 'F') {
				byte |= (c - 'A' + 10);
			}
		}
		binary_data.push_back(byte);
	}

	// Deserialize the secret
	auto &secret_manager = SecretManager::Get(postgres_catalog.GetAttached().GetDatabase());
	MemoryStream stream(data_ptr_cast(binary_data.data()), binary_data.size());
	BinaryDeserializer deserializer(stream);

	deserializer.Begin();
	auto secret = secret_manager.DeserializeSecret(deserializer, secret_name);
	deserializer.End();

	return secret;
}

std::unique_ptr<SecretEntry> PostgresSecretStorage::StoreSecret(std::unique_ptr<const BaseSecret> secret,
                                                           OnCreateConflict on_conflict,
                                                           optional_ptr<CatalogTransaction> transaction) {
	const auto &secret_name = secret->GetName().GetIdentifierName();
	const auto &secret_type = secret->GetType().GetIdentifierName();

	// Check if secret already exists
	auto existing = GetSecretByName(secret_name, transaction);
	if (existing) {
		if (on_conflict == OnCreateConflict::ERROR_ON_CONFLICT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
			                ERR_MSG("Persistent secret with name '", secret_name, "' already exists in secret storage '",
			                        storage_name, "'!"));
		} else if (on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			return nullptr;
		}
		// REPLACE_ON_CONFLICT - continue to overwrite
	}

	// Serialize the secret BEFORE moving it
	std::string serialized = SerializeSecret(*secret);

	// Get the Postgres catalog and transaction
	auto &context = transaction->GetContext();
	auto postgres_catalog_ptr = GetPostgresCatalog(context);
	if (!postgres_catalog_ptr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
		                ERR_MSG("Cannot store secret: database '", attached_database_name, "' is not attached"));
	}
	auto &postgres_catalog = *postgres_catalog_ptr;
	auto &postgres_transaction = PostgresTransaction::Get(context, postgres_catalog);

	// Build the INSERT query based on conflict handling
	const std::string_view on_conflict_clause =
	    on_conflict == OnCreateConflict::ERROR_ON_CONFLICT
	        ? ""
	        : " ON CONFLICT (secret_name) DO UPDATE SET secret_type = EXCLUDED.secret_type, "
	          "serialized_secret = EXCLUDED.serialized_secret";
	const auto query = absl::StrCat("INSERT INTO ", secrets_table_name,
	                                " (secret_name, secret_type, serialized_secret) VALUES (",
	                                SQLString::ToString(secret_name), ", ", SQLString::ToString(secret_type), ", E'",
	                                serialized, "')", on_conflict_clause);

	PostgresConnection &conn = postgres_transaction.GetConnection();
	std::string err_msg;
	int error_code = 0;
	conn.TryQuery(postgres_transaction.GetContext(), query, &err_msg, PostgresParameters(), 0, &error_code);

	// Report the error filtering out the secret
	if (!err_msg.empty()) {
		size_t pos = err_msg.find(serialized);
		if (pos != std::string::npos) {
			err_msg.replace(pos, serialized.length(), "<serialized_secret>");
		}
		THROW_SQL_ERROR(ERR_CODE(error_code), ERR_MSG(err_msg));
	}

	// Return the secret entry
	auto secret_entry = std::make_unique<SecretEntry>(std::move(secret));
	secret_entry->storage_mode = storage_name;
	secret_entry->persist_type = SecretPersistType::PERSISTENT;
	return secret_entry;
}

std::vector<SecretEntry> PostgresSecretStorage::AllSecrets(optional_ptr<CatalogTransaction> transaction) {
	std::vector<SecretEntry> result;

	auto &context = transaction->GetContext();
	auto postgres_catalog_ptr = GetPostgresCatalog(context);
	if (!postgres_catalog_ptr) {
		// Database is not attached, return empty list
		return result;
	}
	auto &postgres_catalog = *postgres_catalog_ptr;
	auto &postgres_transaction = PostgresTransaction::Get(context, postgres_catalog);

	auto query_result =
	    postgres_transaction.Query(absl::StrCat("SELECT secret_name, serialized_secret FROM ", secrets_table_name));

	for (idx_t i = 0; i < query_result->Count(); i++) {
		auto secret_name = query_result->GetString(i, 0);
		auto hex_string = query_result->GetString(i, 1);

		auto secret = DeserializeSecret(postgres_catalog, hex_string, secret_name);
		if (secret) {
			SecretEntry entry(std::move(secret));
			entry.storage_mode = storage_name;
			entry.persist_type = SecretPersistType::PERSISTENT;
			result.push_back(std::move(entry));
		}
	}

	return result;
}

void PostgresSecretStorage::DropSecretByName(const Identifier &name, OnEntryNotFound on_entry_not_found,
                                             optional_ptr<CatalogTransaction> transaction) {
	auto &context = transaction->GetContext();
	auto postgres_catalog_ptr = GetPostgresCatalog(context);
	if (!postgres_catalog_ptr) {
		if (on_entry_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
			                ERR_MSG("Cannot drop secret: database '", attached_database_name, "' is not attached"));
		}
		return;
	}
	auto &postgres_catalog = *postgres_catalog_ptr;

	// Check if secret exists
	auto existing = GetSecretByName(name.GetIdentifierName(), transaction);
	if (!existing && on_entry_not_found == OnEntryNotFound::THROW_EXCEPTION) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
		                ERR_MSG("Failed to remove non-existent persistent secret '", name.GetIdentifierName(),
		                        "' in secret storage '", storage_name, "'"));
	}

	auto &postgres_transaction = PostgresTransaction::Get(context, postgres_catalog);

	// Delete the secret
	postgres_transaction.Query(absl::StrCat("DELETE FROM ", secrets_table_name, " WHERE secret_name = ",
	                                        SQLString::ToString(name.GetIdentifierName())));
}

SecretMatch PostgresSecretStorage::LookupSecret(const std::string &path, const std::string &type,
                                                optional_ptr<CatalogTransaction> transaction) {
	auto best_match = SecretMatch();

	auto &context = transaction->GetContext();
	auto postgres_catalog_ptr = GetPostgresCatalog(context);
	if (!postgres_catalog_ptr) {
		// Database is not attached, return no match
		return best_match;
	}
	auto &postgres_catalog = *postgres_catalog_ptr;

	auto &postgres_transaction = PostgresTransaction::Get(context, postgres_catalog);

	auto query_result = postgres_transaction.Query(absl::StrCat("SELECT secret_name, serialized_secret FROM ",
	                                                            secrets_table_name, " WHERE LOWER(secret_type) = ",
	                                                            SQLString::ToString(absl::AsciiStrToLower(type))));

	for (idx_t i = 0; i < query_result->Count(); i++) {
		auto secret_name = query_result->GetString(i, 0);
		auto hex_string = query_result->GetString(i, 1);

		auto secret = DeserializeSecret(postgres_catalog, hex_string, secret_name);
		if (secret) {
			SecretEntry entry(std::move(secret));
			entry.storage_mode = storage_name;
			entry.persist_type = SecretPersistType::PERSISTENT;
			best_match = SelectBestMatch(entry, path, tie_break_offset, best_match);
		}
	}

	return best_match;
}

std::unique_ptr<SecretEntry> PostgresSecretStorage::GetSecretByName(const std::string &name,
                                                               optional_ptr<CatalogTransaction> transaction) {
	auto &context = transaction->GetContext();
	auto postgres_catalog_ptr = GetPostgresCatalog(context);
	if (!postgres_catalog_ptr) {
		// Database is not attached, return null
		return nullptr;
	}
	auto &postgres_catalog = *postgres_catalog_ptr;
	auto &postgres_transaction = PostgresTransaction::Get(context, postgres_catalog);

	auto result = postgres_transaction.Query(absl::StrCat("SELECT serialized_secret FROM ", secrets_table_name,
	                                                      " WHERE secret_name = ", SQLString::ToString(name)));

	if (result->Count() == 0) {
		return nullptr;
	}

	auto hex_string = result->GetString(0, 0);
	auto secret = DeserializeSecret(postgres_catalog, hex_string, name);
	if (!secret) {
		return nullptr;
	}

	auto secret_entry = std::make_unique<SecretEntry>(std::move(secret));
	secret_entry->storage_mode = storage_name;
	secret_entry->persist_type = SecretPersistType::PERSISTENT;
	return secret_entry;
}

std::string PostgresSecretStorage::SerializeSecret(const BaseSecret &secret) {
	// Serialize the secret to a binary format
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	secret.Serialize(serializer);
	serializer.End();

	// Encode as PostgreSQL hex format (\\x followed by hex digits)
	return absl::StrCat("\\\\x", absl::BytesToHexString(
	                                 std::string_view(const_char_ptr_cast(stream.GetData()), stream.GetPosition())));
}

} // namespace duckdb
