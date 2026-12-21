#include "iresearch/postgres/storage/postgres_catalog.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/synchronization/mutex.h>

#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/postgres/storage/postgres_schema_entry.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/postgres/postgres_oauth.hpp"
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/postgres/postgres_secrets.hpp"
#include "iresearch/postgres/storage/postgres_secret_storage.hpp"
#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/storage/database_size.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/secret/secret_manager.hpp"

namespace duckdb {

std::unique_ptr<TableRef> PostgresCatalog::RemoteExecute(ClientContext &context, const std::string &sql) {
	std::vector<std::unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::FromValue(Value(GetName())));
	args.push_back(ConstantExpression::FromValue(Value(sql)));
	args.push_back(std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_EQUAL,
	                                               std::make_unique<ColumnRefExpression>("suppress_dml_output"),
	                                               ConstantExpression::FromValue(Value::BOOLEAN(true))));
	auto func_ref = std::make_unique<TableFunctionRef>();
	func_ref->function = std::make_unique<FunctionExpression>("postgres_query", std::move(args));
	return func_ref;
}

std::string PostgresCatalog::GetConnectDisplay() {
	if (!connect_display.empty()) {
		// an explicit display string was provided in the ATTACH - this is used by extensions that attach
		// Postgres compatible databases (such as AWS RDS or Redshift) through this extension, so that the
		// prompt can show how the database was attached instead of the Postgres connection we ended up with
		return connect_display;
	}
	// `postgres://<host>[:<port>]` — standard postgres URI shorthand. dbname is already shown
	// via current_database in the prompt, so it's omitted here.
	const auto connection = [&] {
		const absl::MutexLock rds_token_lock(rds_token_mutex);
		return connection_string;
	}();
	std::string_view host, port;
	for (std::string_view pair : absl::StrSplit(connection, ' ', absl::SkipEmpty())) {
		auto eq = pair.find('=');
		if (eq == std::string_view::npos) {
			continue;
		}
		auto key = pair.substr(0, eq);
		auto val = pair.substr(eq + 1);
		if (key == "host") {
			host = val;
		} else if (key == "port") {
			port = val;
		}
	}
	return absl::StrCat("postgres://", host, port.empty() ? "" : ":", port);
}

std::unique_ptr<SecretEntry> GetSecret(ClientContext &context, const std::string &secret_name) {
	auto &secret_manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	auto secret_entry = secret_manager.GetSecretByName(transaction, secret_name);
	if (secret_entry) {
		return secret_entry;
	}
	secret_entry = secret_manager.GetSecretByName(transaction, secret_name, "local_file");
	if (secret_entry) {
		return secret_entry;
	}
	return nullptr;
}

PostgresCatalog::PostgresCatalog(ClientContext &ctx, AttachedDatabase &db_p, std::string attach_path_p, std::string credentials_p,
                                 AccessMode access_mode, std::vector<std::string> schemas_to_load,
                                 PostgresIsolationLevel isolation_level, const std::string &secret_name,
                                 SecretStorageTable secret_storage_table_p, PostgresTextProtocolMode text_protocol_mode,
                                 PostgresRemoteMode remote_mode, std::string connect_display_p)
    : Catalog(db_p), attach_path(std::move(attach_path_p)), credentials(std::move(credentials_p)),
      access_mode(access_mode), isolation_level(isolation_level), text_protocol_mode(text_protocol_mode),
      remote_mode(remote_mode), schemas(*this, schemas_to_load),
      connection_pool(std::make_shared<PostgresConnectionPool>(*this, ctx)),
      default_schema(schemas_to_load.size() > 0 ? Identifier(schemas_to_load[0]) : Identifier()),
      secret_storage_table(std::move(secret_storage_table_p)), connect_display(std::move(connect_display_p)) {
	auto secret_entry = GetSecretEntry(ctx, secret_name);
	this->rds_token_config = PostgresAws::ExtractTokenConfigFromSecret(secret_entry);
	if (!rds_token_config.Enabled()) {
		this->connection_string = CreateConnectionString(secret_entry, credentials + attach_path);
	}

	if (default_schema.empty()) {
		default_schema = "public";
	}

	PostgresPoolConnection connection;
	{
		auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(ctx);
		connection = connection_pool->Acquire();
	}
	this->version = connection.GetConnection().GetPostgresVersion(ctx);
}

std::unique_ptr<SecretEntry> PostgresCatalog::GetSecretEntry(ClientContext &ctx, const std::string &secret_name) {
	std::string name = secret_name;
	// if no secret is specified we default to the unnamed postgres secret, if it exists
	bool explicit_secret = !name.empty();
	if (!explicit_secret) {
		// look up settings from the default unnamed postgres secret if none is provided
		name = "__default_postgres";
	}
	auto secret_entry = GetSecret(ctx, name);
	if (!secret_entry && explicit_secret) {
		// secret not found and one was explicitly provided - throw an error
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
		                ERR_MSG("Secret with name \"", secret_name, "\" not found"));
	}
	return secret_entry;
}

std::string PostgresCatalog::CreateConnectionString(optional_ptr<SecretEntry> secret_entry, const std::string &attach_path) {
	if (secret_entry) {
		// secret found - read data
		const auto &kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);

		// if URI is specified, we use it as a connection string
		Value uri_val = kv_secret.TryGetValue("uri");
		if (!uri_val.IsNull()) {
			// no other options can be specified along with the URI
			for (const std::string &opt_name : PostgresSecrets::ConnectionOptionNames()) {
				if (!kv_secret.TryGetValue(Identifier(opt_name)).IsNull()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
					                ERR_MSG("Options with name \"", opt_name,
					                        "\" cannot be specified when 'URI' option is specified"));
				}
			}
			// attach path must be empty
			if (!attach_path.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("ATTACH path must be empty when 'URI' option is specified, was: \"", attach_path,
				                        "\""));
			}
			return uri_val.ToString();
		}

		const auto options =
		    absl::StrJoin(PostgresSecrets::ConnectionOptionNames(), "", [&](std::string *out, const std::string &opt_name) {
			    out->append(PostgresUtils::ExtractConnectionOption(kv_secret, opt_name));
		    });
		return absl::StrCat(options, attach_path);
	}
	return attach_path;
}

std::string PostgresCatalog::GetConnectionString() {
	if (!rds_token_config.Enabled()) {
		return connection_string;
	}

	// AWS RDS IAM token hadling below
	const absl::MutexLock rds_token_lock(rds_token_mutex);

	auto now = std::chrono::steady_clock::now();
	bool expired = false;
	if (rds_token.empty()) {
		expired = true;
	} else {
		int64_t age_seconds = std::chrono::duration_cast<std::chrono::seconds>(now - rds_token_last_refreshed).count();
		expired = age_seconds > rds_token_config.MaxAgeSeconds();
	}

	if (expired) {
		this->rds_token = PostgresAws::GenerateRdsAuthToken(GetAttached(), rds_token_config);
		this->rds_token_last_refreshed = now;
		this->connection_string = absl::StrCat(rds_token_config.base_connection_string, credentials, "password=",
		                                       PostgresUtils::EscapeConnectionString(rds_token), " ", attach_path);
	}
	return connection_string;
}

PostgresCatalog::~PostgresCatalog() = default;

void PostgresCatalog::Initialize(bool load_builtin) {
	(void)load_builtin;
	RegisterSecretStorage();
}

optional_ptr<CatalogEntry> PostgresCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	auto &postgres_transaction = PostgresTransaction::Get(transaction.GetContext(), *this);
	auto entry = schemas.GetEntry(transaction.GetContext(), postgres_transaction,
	                              info.GetQualifiedName().Schema().GetIdentifierName());
	if (entry) {
		switch (info.on_conflict) {
		case OnCreateConflict::REPLACE_ON_CONFLICT: {
			DropInfo try_drop;
			try_drop.type = CatalogType::SCHEMA_ENTRY;
			try_drop.SetName(info.GetQualifiedName().Schema());
			try_drop.if_not_found = OnEntryNotFound::RETURN_NULL;
			try_drop.cascade = false;
			schemas.DropEntry(postgres_transaction, try_drop);
			break;
		}
		case OnCreateConflict::IGNORE_ON_CONFLICT:
			return entry;
		case OnCreateConflict::ERROR_ON_CONFLICT:
		default:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_SCHEMA),
			                ERR_MSG("Failed to create schema ", SQLQuotedIdentifier::ToString(info.GetQualifiedName().Schema()),
			                        ": schema already exists"));
		}
	}
	return schemas.CreateSchema(postgres_transaction, info);
}

void PostgresCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	auto &postgres_transaction = PostgresTransaction::Get(context, *this);
	return schemas.DropEntry(postgres_transaction, info);
}

void PostgresCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	auto &postgres_transaction = PostgresTransaction::Get(context, *this);
	schemas.Scan(context, postgres_transaction,
	             [&](CatalogEntry &schema) { callback(schema.Cast<PostgresSchemaEntry>()); });
}

optional_ptr<SchemaCatalogEntry> PostgresCatalog::LookupSchema(CatalogTransaction transaction,
                                                               const EntryLookupInfo &schema_lookup,
                                                               OnEntryNotFound if_not_found) {
	auto schema_name = schema_lookup.GetEntryName();
	auto &postgres_transaction = PostgresTransaction::Get(transaction.GetContext(), *this);
	if (schema_name == "pg_temp") {
		schema_name = postgres_transaction.GetTemporarySchema();
	}
	auto entry = schemas.GetEntry(transaction.GetContext(), postgres_transaction, schema_name);
	if (!entry && if_not_found != OnEntryNotFound::RETURN_NULL) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA), ERR_MSG("Schema with name \"", schema_name, "\" not found"));
	}
	return reinterpret_cast<SchemaCatalogEntry *>(entry.get());
}

bool PostgresCatalog::InMemory() {
	return false;
}

std::string PostgresCatalog::GetDBPath() {
	return attach_path;
}

DatabaseSize PostgresCatalog::GetDatabaseSize(ClientContext &context) {
	auto &postgres_transaction = PostgresTransaction::Get(context, *this);
	auto result = postgres_transaction.Query("SELECT pg_database_size(current_database());");
	DatabaseSize size;
	size.free_blocks = 0;
	size.total_blocks = 0;
	size.used_blocks = 0;
	size.wal_size = 0;
	size.block_size = 0;
	size.bytes = result->GetInt64(0, 0);
	return size;
}

void PostgresCatalog::ClearCache() {
	{
		absl::MutexLock guard(describe_cache_lock);
		describe_cache.clear();
	}
	schemas.ClearEntries();
}

void PostgresCatalog::RegisterSecretStorage() {
	// SECRET_STORAGE_TABLE = '' is specified, in this case
	// we don't even proble the DB
	if (secret_storage_table.DisabledByUser()) {
		return;
	}

	// Look up whether the table exists in DB
	auto connection = connection_pool->Acquire();
	bool secret_storage_table_exists = secret_storage_table.Exists(connection.GetConnection());

	std::string attached_database_name = GetAttached().GetName().GetIdentifierName();

	if (!secret_storage_table_exists) {
		if (!secret_storage_table.specified_explicitly) {
			// Table does not exist and SECRET_STORAGE_TABLE was not specified by user -
			// no secret storage is registered in this case
			return;
		}

		// Table does not exist and was requested by user - creating it in this PG catalog
		int create_table_code = 0;
		std::string create_table_error = secret_storage_table.Create(connection.GetConnection(), create_table_code);
		if (!create_table_error.empty()) {
			THROW_SQL_ERROR(ERR_CODE(create_table_code),
			                ERR_MSG("Error initializing secrets storage table, name: \"", secret_storage_table.name,
			                        "\" in attached database: \"", attached_database_name, "\": ", create_table_error));
		}
	}

	// At this point we are sure that table exists, lets register a secret storage
	// that will read/write this table
	auto &secret_manager = SecretManager::Get(GetAttached().GetDatabase());
	auto secret_storage_name = absl::StrCat("postgres_", attached_database_name);

	// Register the secret storage, name and tie-break clashes handling needs
	// to be improved in secret manager.
	for (;;) {
		try {
			auto secret_storage = std::make_unique<PostgresSecretStorage>(secret_storage_name, attached_database_name,
			                                                       secret_storage_table.name);
			secret_manager.LoadSecretStorage(std::move(secret_storage));
		} catch (const irs::SqlException &e) {
			if (e.Error().errcode == ERRCODE_DUPLICATE_OBJECT) {
				// Storage already exists - this is fine, reuse the existing one
				return;
			}
			if (e.Message().find("tie break score collides") != std::string::npos) {
				// Got a tie break offset clash, lets try again, static offset source is incremented
				// in the constructor of the PostgresSecretStorage.
				continue;
			}

			// Some other error has happened
			throw;
		}
	}
}

dbconnector::attached::AttachedCatalog PostgresCatalog::Lookup(ClientContext &ctx, const Identifier &name) {
	using namespace dbconnector::attached;

	AttachedCatalog attached_catalog = AttachedCatalog::Lookup(ctx, "postgres", name);
	if (!attached_catalog) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
		                ERR_MSG("Attached PostgreSQL database not found in the specified client session, name: ",
		                        SQLQuotedIdentifier::ToString(name)));
	}
	return attached_catalog;
}

} // namespace duckdb
