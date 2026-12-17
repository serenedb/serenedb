#include "iresearch/iceberg/catalog/rest/storage/iceberg_table_secret_provider.hpp"

#include "iresearch/catalog/catalog.hpp"
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/exception.hpp"
#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/main/secret/secret_manager.hpp"

#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/oauth2.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/sigv4.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/iceberg/iceberg_logging.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

const char *IcebergTableSecretProvider::Provider() {
	return "iceberg";
}

static void AddHTTPSecretValueToOptions(const KeyValueSecret &http_secret, const std::string &key,
                                        case_insensitive_map_t<Value> &options) {
	auto value = http_secret.TryGetValue(Identifier(key));
	if (!value.IsNull()) {
		options[key] = value;
	}
}

void IcebergTableSecretProvider::AddHTTPSecretsToOptions(SecretEntry &http_secret_entry,
                                                         case_insensitive_map_t<Value> &options) {
	auto http_kv_secret = dynamic_cast<const KeyValueSecret &>(*http_secret_entry.secret);

	options["http_proxy"] =
	    http_kv_secret.TryGetValue("http_proxy").IsNull() ? "" : http_kv_secret.TryGetValue("http_proxy").ToString();
	options["verify_ssl"] = http_kv_secret.TryGetValue("verify_ssl").IsNull()
	                            ? Value::BOOLEAN(true)
	                            : http_kv_secret.TryGetValue("verify_ssl").DefaultCastAs(LogicalType::BOOLEAN);
	AddHTTPSecretValueToOptions(http_kv_secret, "http_proxy_username", options);
	AddHTTPSecretValueToOptions(http_kv_secret, "http_proxy_password", options);
	AddHTTPSecretValueToOptions(http_kv_secret, "extra_http_headers", options);
}

static Value RefreshInfoToStruct(const Value &refresh_info) {
	if (refresh_info.type().id() == LogicalTypeId::STRUCT) {
		return refresh_info;
	}
	if (refresh_info.type().id() != LogicalTypeId::MAP) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Invalid input passed to refresh_info"));
	}

	child_list_t<Value> struct_fields;
	for (const auto &kv_child : MapValue::GetChildren(refresh_info)) {
		auto kv_pair = StructValue::GetChildren(kv_child);
		if (kv_pair.size() != 2) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Invalid input passed to refresh_info"));
		}
		struct_fields.emplace_back(kv_pair[0].ToString(), kv_pair[1]);
	}
	return Value::STRUCT(std::move(struct_fields));
}

static std::unique_ptr<BaseSecret> BuildVendedSecret(CreateSecretInput &input) {
	auto secret = std::make_unique<KeyValueSecret>(input.scope, input.type, input.provider, input.name);
	secret->redact_keys = {"secret", "session_token", "bearer_token", "http_proxy_password"};

	if (input.type == "r2") {
		auto account_id_entry = input.options.find("account_id");
		if (account_id_entry != input.options.end()) {
			// Match httpfs' R2 defaults, but let explicitly vended options override them.
			if (input.options.find("endpoint") == input.options.end()) {
				secret->secret_map["endpoint"] =
				    absl::StrCat(account_id_entry->second.ToString(), ".r2.cloudflarestorage.com");
			}
			if (input.options.find("url_style") == input.options.end()) {
				secret->secret_map["url_style"] = "path";
			}
		}
	}

	for (auto &option : input.options) {
		auto key = absl::AsciiStrToLower(option.first);
		if (key == "account_id") {
			continue;
		}
		if (key == "catalog_name" || key == "schema" || key == "table") {
			continue;
		}
		if (key == "refresh_info") {
			secret->secret_map[Identifier(key)] = RefreshInfoToStruct(option.second);
			continue;
		}
		secret->secret_map[Identifier(key)] = option.second;
	}
	return std::move(secret);
}

static std::string GetRequiredRefreshOption(const CreateSecretInput &input, const std::string &key) {
	auto entry = input.options.find(key);
	if (entry == input.options.end() || entry->second.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Missing '", key, "' in Iceberg vended credential refresh_info"));
	}
	return entry->second.ToString();
}

static bool SecretHasHTTPProxy(const SecretEntry &entry) {
	auto http_kv_secret = dynamic_cast<const KeyValueSecret &>(*entry.secret);
	return !http_kv_secret.TryGetValue("http_proxy").IsNull();
}

static std::unique_ptr<SecretEntry> GetNamedHTTPProxySecret(ClientContext &context, const std::string &secret_name) {
	if (secret_name.empty()) {
		return nullptr;
	}
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	auto secret_entry = context.db->GetSecretManager().GetSecretByName(transaction, secret_name);
	if (!secret_entry) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT), ERR_MSG("Secret '", secret_name, "' not found"));
	}
	if (SecretHasHTTPProxy(*secret_entry)) {
		return secret_entry;
	}
	return nullptr;
}

static std::unique_ptr<SecretEntry> LookupHTTPSecretForCatalog(ClientContext &context, IcebergCatalog &catalog) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	auto catalog_url = catalog.GetBaseUrl().GetURLEncoded();
	auto secret_match = context.db->GetSecretManager().LookupSecret(transaction, catalog_url, "http");
	if (!secret_match.HasMatch()) {
		return nullptr;
	}
	return std::move(secret_match.secret_entry);
}

std::unique_ptr<SecretEntry> IcebergTableSecretProvider::GetHTTPSecretForCatalog(ClientContext &context,
                                                                            IcebergCatalog &catalog) {
	switch (catalog.auth_handler->type) {
	case IcebergAuthorizationType::SIGV4: {
		auto &sigv4 = catalog.auth_handler->Cast<SIGV4Authorization>();
		auto named_secret = GetNamedHTTPProxySecret(context, sigv4.secret);
		if (named_secret) {
			return named_secret;
		}
		return LookupHTTPSecretForCatalog(context, catalog);
	}
	case IcebergAuthorizationType::OAUTH2:
		return LookupHTTPSecretForCatalog(context, catalog);
	default:
		return nullptr;
	}
	return nullptr;
}

static CreateSecretInput ReVendVendedCredentials(ClientContext &context, CreateSecretInput &input) {
	auto catalog_name = Identifier(GetRequiredRefreshOption(input, "catalog_name"));
	auto schema_name = Identifier(GetRequiredRefreshOption(input, "schema"));
	auto table_name = Identifier(GetRequiredRefreshOption(input, "table"));

	auto &catalog = Catalog::GetCatalog(context, Identifier(catalog_name));
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	CatalogTransaction catalog_transaction(catalog, context);

	auto schema_entry =
	    ic_catalog.GetSchemas().GetEntry(context, schema_name.GetIdentifierName(), OnEntryNotFound::THROW_EXCEPTION);
	auto &iceberg_schema = schema_entry->Cast<IcebergSchemaEntry>();
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(catalog_name, schema_name, table_name));
	auto table_entry_p = iceberg_schema.LookupEntry(catalog_transaction, lookup);
	if (!table_entry_p) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
		                ERR_MSG("Table by name ", SQLQuotedIdentifier::ToString(table_name),
		                        " could not be located in secret refresh"));
	}
	auto &table_entry = table_entry_p->Cast<IcebergTableSchemaVersion>();
	auto &table_info = table_entry.table_info;

	auto refreshed_credentials =
	    IRCAPI::GetTableCredentials(context, ic_catalog, iceberg_schema, table_name.GetIdentifierName());
	if (refreshed_credentials.error_) {
		THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForHttpStatus(refreshed_credentials.status_)),
		                ERR_MSG("Could not refresh Iceberg vended credentials for table '",
		                        table_name.GetIdentifierName(), "': GetTableInformation returned response code ",
		                        magic_enum::enum_name(ToHTTPStatusCode(refreshed_credentials.status_)),
		                        " with message \"", refreshed_credentials.error_->_error.message, "\""));
	}
	auto credentials = table_info.GetVendedCredentials(context, refreshed_credentials.result_->storage_credentials);

	optional_ptr<CreateSecretInput> match;
	if (credentials.config) {
		match = credentials.config.get();
	} else {
		for (auto &candidate : credentials.storage_credentials) {
			if (candidate.scope == input.scope) {
				match = &candidate;
				break;
			}
		}
		if (!match && credentials.storage_credentials.size() == 1) {
			match = &credentials.storage_credentials[0];
		}
	}
	if (!match) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
		                ERR_MSG("Could not refresh Iceberg vended credentials for table ",
		                        SQLQuotedIdentifier::ToString(table_name),
		                        ": no matching credential was re-vended"));
	}

	auto result = std::move(*match);
	result.name = input.name;
	result.scope = input.scope;
	result.type = input.type;
	result.provider = input.provider;
	result.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	result.persist_type = input.persist_type;

	auto http_secret_entry = IcebergTableSecretProvider::GetHTTPSecretForCatalog(context, ic_catalog);
	if (http_secret_entry) {
		IcebergTableSecretProvider::AddHTTPSecretsToOptions(*http_secret_entry, result.options);
	}
	return result;
}

bool IcebergTableSecretProvider::SupportsStorageType(const std::string &storage_type) {
	return absl::EqualsIgnoreCase(storage_type, "s3") || absl::EqualsIgnoreCase(storage_type, "gcs") ||
	       absl::EqualsIgnoreCase(storage_type, "r2");
}

std::unique_ptr<BaseSecret> IcebergTableSecretProvider::CreateSecret(ClientContext &context, CreateSecretInput &input) {
	if (input.options.find("catalog_name") != input.options.end()) {
		DUCKDB_LOG_DEBUG(context, "Refreshing Iceberg vended credentials for secret '%s'", input.name);
		auto revended = ReVendVendedCredentials(context, input);
		return BuildVendedSecret(revended);
	}
	return BuildVendedSecret(input);
}

Value IcebergTableSecretProvider::MakeRefreshInfo(const std::string &catalog_name, const std::string &schema_name,
                                                  const std::string &table_name) {
	child_list_t<Value> fields;
	fields.emplace_back("catalog_name", Value(catalog_name));
	fields.emplace_back("schema", Value(schema_name));
	fields.emplace_back("table", Value(table_name));
	return Value::STRUCT(std::move(fields));
}

void IcebergTableSecretProvider::Register(BuiltinFunctions &loader) {
	for (const char *type : {"s3", "gcs", "r2"}) {
		CreateSecretFunction function = {type, Provider(), CreateSecret};

		function.named_parameters["refresh_info"] = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);

		function.named_parameters["key_id"] = LogicalType::VARCHAR;
		function.named_parameters["secret"] = LogicalType::VARCHAR;
		function.named_parameters["session_token"] = LogicalType::VARCHAR;
		function.named_parameters["region"] = LogicalType::VARCHAR;
		function.named_parameters["endpoint"] = LogicalType::VARCHAR;
		function.named_parameters["url_style"] = LogicalType::VARCHAR;
		function.named_parameters["use_ssl"] = LogicalType::BOOLEAN;
		function.named_parameters["verify_ssl"] = LogicalType::BOOLEAN;
		function.named_parameters["kms_key_id"] = LogicalType::VARCHAR;
		function.named_parameters["url_compatibility_mode"] = LogicalType::BOOLEAN;
		function.named_parameters["requester_pays"] = LogicalType::BOOLEAN;
		function.named_parameters["bearer_token"] = LogicalType::VARCHAR;
		function.named_parameters["account_id"] = LogicalType::VARCHAR;
		function.named_parameters["expires_at"] = LogicalType::VARCHAR;
		function.named_parameters["http_proxy"] = LogicalType::VARCHAR;
		function.named_parameters["http_proxy_username"] = LogicalType::VARCHAR;
		function.named_parameters["http_proxy_password"] = LogicalType::VARCHAR;
		function.named_parameters["extra_http_headers"] = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);

		loader.AddFunction(function);
	}
}

} // namespace duckdb
