#include "iresearch/postgres/storage/postgres_secret_storage.hpp"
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

string SecretStorageTable::default_name = "duckdb_secrets";

SecretStorageTable::SecretStorageTable(string name_p, bool specified_explicitly_p)
    : name(specified_explicitly_p ? std::move(name_p) : default_name), specified_explicitly(specified_explicitly_p) {
}

bool SecretStorageTable::Exists(PostgresConnection &connection) {
	if (name.empty()) {
		return false;
	}

	// Check whether the table exists, 'to_regclass' should require the least priviliges
	{
		string query = StringUtil::Format("SELECT to_regclass('%s')", name);
		string err_msg;
		auto res = connection.TryQuery(nullptr, query, &err_msg);
		if (err_msg.empty()) {
			return !res->IsNull(0, 0);
		}
	}

	// 'to_regclass()' has returned an error, either the name is invalid
	// or we are talking with a Postgres-lookalike that does not have 'to_regclass()',
	// lets try the SQL standard way instead
	{
		string query = R"(SELECT EXISTS (
			SELECT 1
			FROM information_schema.tables
			WHERE table_schema = 
				CASE WHEN ')" +
		               name + R"(' LIKE '%.%'
				THEN split_part(')" +
		               name + R"(', '.', 1)
				ELSE 'public'
				END
			AND table_name = 
				CASE
				WHEN ')" +
		               name + R"(' LIKE '%.%'
				THEN split_part(')" +
		               name + R"(', '.', 2)
				ELSE ')" +
		               name + R"('
				END
	))";
		string err_msg;
		auto res = connection.TryQuery(nullptr, query, &err_msg);
		if (!err_msg.empty()) {
			// Information schema query also errored, giving up
			return false;
		}
		return res->GetBool(0, 0);
	}
}

string SecretStorageTable::Create(PostgresConnection &connection) {
	// Create the table to store secrets, 'IF NOT EXISTS' added due to the race on the
	// existence pre-check in PostgresCatalog::Initialize
	string create_table_query = StringUtil::Format(R"(
		CREATE TABLE IF NOT EXISTS %s (
			secret_name VARCHAR PRIMARY KEY,
			secret_type VARCHAR NOT NULL,
			serialized_secret BYTEA NOT NULL
		)
	)",
	                                               name);
	string err_msg;
	connection.TryQuery(nullptr, create_table_query, &err_msg);
	return err_msg;
}

bool SecretStorageTable::DisabledByUser() {
	return specified_explicitly && name.empty();
}

// Helper function to escape SQL strings
static string EscapeSQLString(const string &str) {
	string result;
	for (char c : str) {
		if (c == '\'') {
			result += "''";
		} else {
			result += c;
		}
	}
	return result;
}

// Initialize static counter starting at 25
std::atomic<int64_t> PostgresSecretStorage::next_tie_break_offset(25);

int64_t PostgresSecretStorage::GetNextTieBreakOffset() {
	return next_tie_break_offset.fetch_add(1, std::memory_order_acq_rel);
}

PostgresSecretStorage::PostgresSecretStorage(const string &storage_name, string attached_database_name_p,
                                             string secrets_table_name_p)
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

unique_ptr<const BaseSecret> PostgresSecretStorage::DeserializeSecret(PostgresCatalog &postgres_catalog,
                                                                      const string &hex_string_ref,
                                                                      const string &secret_name) {
	// Parse the hex string (format: \x followed by hex digits)
	if (hex_string_ref.size() < 2 || hex_string_ref[0] != '\\' || hex_string_ref[1] != 'x') {
		return nullptr;
	}

	auto hex_data = hex_string_ref.c_str() + 2;
	auto hex_size = hex_string_ref.size() - 2;

	// Convert hex to binary
	vector<uint8_t> binary_data;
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

unique_ptr<SecretEntry> PostgresSecretStorage::StoreSecret(unique_ptr<const BaseSecret> secret,
                                                           OnCreateConflict on_conflict,
                                                           optional_ptr<CatalogTransaction> transaction) {
	string secret_name = secret->GetName().GetIdentifierName();
	string secret_type = secret->GetType().GetIdentifierName();

	// Check if secret already exists
	auto existing = GetSecretByName(secret_name, transaction);
	if (existing) {
		if (on_conflict == OnCreateConflict::ERROR_ON_CONFLICT) {
			throw InvalidInputException("Persistent secret with name '%s' already exists in secret storage '%s'!",
			                            secret_name, storage_name);
		} else if (on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			return nullptr;
		}
		// REPLACE_ON_CONFLICT - continue to overwrite
	}

	// Serialize the secret BEFORE moving it
	string serialized = SerializeSecret(*secret);

	// Get the Postgres catalog and transaction
	auto &context = transaction->GetContext();
	auto postgres_catalog_ptr = GetPostgresCatalog(context);
	if (!postgres_catalog_ptr) {
		throw InvalidInputException("Cannot store secret: database '%s' is not attached", attached_database_name);
	}
	auto &postgres_catalog = *postgres_catalog_ptr;
	auto &postgres_transaction = PostgresTransaction::Get(context, postgres_catalog);

	string escaped_name = EscapeSQLString(secret_name);
	string escaped_type = EscapeSQLString(secret_type);

	// Build the INSERT query based on conflict handling
	string query;
	if (on_conflict == OnCreateConflict::ERROR_ON_CONFLICT) {
		query = StringUtil::Format(
		    "INSERT INTO %s (secret_name, secret_type, serialized_secret) VALUES ('%s', '%s', E'%s')",
		    secrets_table_name, escaped_name, escaped_type, serialized);
	} else {
		// REPLACE_ON_CONFLICT or IGNORE (though IGNORE is handled above)
		query = StringUtil::Format(
		    "INSERT INTO %s (secret_name, secret_type, serialized_secret) VALUES ('%s', '%s', E'%s') "
		    "ON CONFLICT (secret_name) DO UPDATE SET secret_type = EXCLUDED.secret_type, "
		    "serialized_secret = EXCLUDED.serialized_secret",
		    secrets_table_name, escaped_name, escaped_type, serialized);
	}

	PostgresConnection &conn = postgres_transaction.GetConnection();
	string err_msg;
	conn.TryQuery(postgres_transaction.GetContext(), query, &err_msg);

	// Report the error filtering out the secret
	if (!err_msg.empty()) {
		size_t pos = err_msg.find(serialized);
		if (pos != std::string::npos) {
			err_msg.replace(pos, serialized.length(), "<serialized_secret>");
		}
		throw IOException(err_msg);
	}

	// Return the secret entry
	auto secret_entry = make_uniq<SecretEntry>(std::move(secret));
	secret_entry->storage_mode = storage_name;
	secret_entry->persist_type = SecretPersistType::PERSISTENT;
	return secret_entry;
}

vector<SecretEntry> PostgresSecretStorage::AllSecrets(optional_ptr<CatalogTransaction> transaction) {
	vector<SecretEntry> result;

	auto &context = transaction->GetContext();
	auto postgres_catalog_ptr = GetPostgresCatalog(context);
	if (!postgres_catalog_ptr) {
		// Database is not attached, return empty list
		return result;
	}
	auto &postgres_catalog = *postgres_catalog_ptr;
	auto &postgres_transaction = PostgresTransaction::Get(context, postgres_catalog);

	string query = StringUtil::Format("SELECT secret_name, serialized_secret FROM %s", secrets_table_name);
	auto query_result = postgres_transaction.Query(query);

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
			throw InvalidInputException("Cannot drop secret: database '%s' is not attached", attached_database_name);
		}
		return;
	}
	auto &postgres_catalog = *postgres_catalog_ptr;

	// Check if secret exists
	auto existing = GetSecretByName(name.GetIdentifierName(), transaction);
	if (!existing && on_entry_not_found == OnEntryNotFound::THROW_EXCEPTION) {
		throw InvalidInputException("Failed to remove non-existent persistent secret '%s' in secret storage '%s'",
		                            name.GetIdentifierName(), storage_name);
	}

	auto &postgres_transaction = PostgresTransaction::Get(context, postgres_catalog);

	// Delete the secret
	string escaped_name = EscapeSQLString(name.GetIdentifierName());
	string query = StringUtil::Format("DELETE FROM %s WHERE secret_name = '%s'", secrets_table_name, escaped_name);
	postgres_transaction.Query(query);
}

SecretMatch PostgresSecretStorage::LookupSecret(const string &path, const string &type,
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

	string escaped_type = EscapeSQLString(StringUtil::Lower(type));
	string query = StringUtil::Format("SELECT secret_name, serialized_secret FROM %s WHERE LOWER(secret_type) = '%s'",
	                                  secrets_table_name, escaped_type);
	auto query_result = postgres_transaction.Query(query);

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

unique_ptr<SecretEntry> PostgresSecretStorage::GetSecretByName(const string &name,
                                                               optional_ptr<CatalogTransaction> transaction) {
	auto &context = transaction->GetContext();
	auto postgres_catalog_ptr = GetPostgresCatalog(context);
	if (!postgres_catalog_ptr) {
		// Database is not attached, return null
		return nullptr;
	}
	auto &postgres_catalog = *postgres_catalog_ptr;
	auto &postgres_transaction = PostgresTransaction::Get(context, postgres_catalog);

	string escaped_name = EscapeSQLString(name);
	string query = StringUtil::Format("SELECT serialized_secret FROM %s WHERE secret_name = '%s'", secrets_table_name,
	                                  escaped_name);
	auto result = postgres_transaction.Query(query);

	if (result->Count() == 0) {
		return nullptr;
	}

	auto hex_string = result->GetString(0, 0);
	auto secret = DeserializeSecret(postgres_catalog, hex_string, name);
	if (!secret) {
		return nullptr;
	}

	auto secret_entry = make_uniq<SecretEntry>(std::move(secret));
	secret_entry->storage_mode = storage_name;
	secret_entry->persist_type = SecretPersistType::PERSISTENT;
	return secret_entry;
}

string PostgresSecretStorage::SerializeSecret(const BaseSecret &secret) {
	// Serialize the secret to a binary format
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	secret.Serialize(serializer);
	serializer.End();

	// Encode as PostgreSQL hex format (\\x followed by hex digits)
	auto data = stream.GetData();
	auto size = stream.GetPosition();
	string result = "\\\\x";
	result.reserve(size * 2 + 3);

	const char *hex_chars = "0123456789abcdef";
	for (idx_t i = 0; i < size; i++) {
		result.push_back(hex_chars[(data[i] >> 4) & 0xF]);
		result.push_back(hex_chars[data[i] & 0xF]);
	}

	return result;
}

} // namespace duckdb
