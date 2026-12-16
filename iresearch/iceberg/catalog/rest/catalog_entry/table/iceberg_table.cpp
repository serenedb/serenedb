#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/main/settings.hpp"

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/common/types/string.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/common/file_system.hpp"

#include "iresearch/iceberg/iceberg_logging.hpp"

#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/oauth2.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/sigv4.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/none.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/sigv4_utils.hpp"
#include "iresearch/iceberg/catalog/rest/storage/iceberg_table_secret_provider.hpp"
#include "iresearch/iceberg/core/expression/iceberg_transform.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"

#include "iresearch/common/sql_identifier.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <climits>

namespace duckdb {

static void ParseGCSConfigOptions(const case_insensitive_map_t<std::string> &config,
                                  case_insensitive_map_t<Value> &options) {
	// Parse GCS-specific configuration.
	auto token_it = config.find("gcs.oauth2.token");
	if (token_it != config.end()) {
		options["bearer_token"] = token_it->second;
	}
}

static void ParseAzureConfigOptions(const case_insensitive_map_t<std::string> &config,
                                    case_insensitive_map_t<Value> &options) {
	static constexpr std::string_view ADLS_SAS_TOKEN_PREFIX = "adls.sas-token.";

	for (auto &entry : config) {
		// SAS token config format is e.g. {adls.sas-token.<account-name>.dfs.core.windows.net, <token>}
		if (absl::StartsWith(entry.first, ADLS_SAS_TOKEN_PREFIX)) {
			const auto host = std::string_view {entry.first}.substr(ADLS_SAS_TOKEN_PREFIX.length());
			// Extract account name
			const auto dot_pos = host.find('.');
			const auto account_name = host.substr(0, dot_pos);

			if (!account_name.empty() && !entry.second.empty()) {
				options["account_name"] = account_name;
				// The host is <account-name>.<service>.<endpoint-suffix>, and the suffix is not always
				// core.windows.net (e.g. OneLake vends adls.sas-token.onelake.dfs.fabric.microsoft.com).
				// The Azure SDK defaults to core.windows.net unless EndpointSuffix is set explicitly.
				std::string_view endpoint_suffix;
				if (dot_pos != std::string_view::npos) {
					auto suffix_pos = host.find('.', dot_pos + 1);
					if (suffix_pos != std::string_view::npos && suffix_pos + 1 < host.size()) {
						endpoint_suffix = host.substr(suffix_pos + 1);
					}
				}
				options["connection_string"] =
				    absl::StrCat("AccountName=", account_name, ";SharedAccessSignature=", entry.second,
				                 endpoint_suffix.empty() ? "" : ";EndpointSuffix=", endpoint_suffix);

				// For now, only process the first {storage account, token} pair we find in the config
				return;
			}
		}
	}
}

static void ParseS3ConfigOptions(const case_insensitive_map_t<std::string> &config, case_insensitive_map_t<Value> &options) {
	// Set of recognized S3 config parameters and the duckdb secret option that matches it.
	static const case_insensitive_map_t<std::string> config_to_option = {{"s3.access-key-id", "key_id"},
	                                                                {"s3.secret-access-key", "secret"},
	                                                                {"s3.session-token", "session_token"},
	                                                                {"s3.session-token-expires-at-ms", "expires_at"},
	                                                                {"s3.region", "region"},
	                                                                {"region", "region"},
	                                                                {"client.region", "region"},
	                                                                {"s3.endpoint", "endpoint"}};

	for (auto &entry : config) {
		auto it = config_to_option.find(entry.first);
		if (it != config_to_option.end()) {
			options[it->second] = entry.second;
		}
	}
}
std::string RetrieveRegion(DBConfig &db_config) {
	char *retrieved_region = std::getenv("AWS_REGION");
	if (retrieved_region) {
		return retrieved_region;
	}
	retrieved_region = std::getenv("AWS_DEFAULT_REGION");
	if (retrieved_region) {
		return retrieved_region;
	}

	Value region_value;
	if (db_config.TryGetCurrentSetting("s3_region", region_value)) {
		return region_value.ToString();
	}

	return "";
}
static void ParseConfigOptions(const case_insensitive_map_t<std::string> &config, case_insensitive_map_t<Value> &options,
                               ClientContext &context, const std::string &storage_type = "s3") {
	if (config.empty()) {
		return;
	}

	// Parse storage-specific config options
	if (storage_type == "gcs") {
		ParseGCSConfigOptions(config, options);
	} else if (storage_type == "azure") {
		ParseAzureConfigOptions(config, options);
	} else {
		// Default to S3 parsing for backward compatibility
		ParseS3ConfigOptions(config, options);

		if (options.find("region") == options.end()) {
			const std::string region = RetrieveRegion(DBConfig::GetConfig(context));

			if (region.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("No region was provided via the vended credentials, and no region could be found "
				                        "via environment variables. Please provide a default_region for the Iceberg "
				                        "Catalog when attaching"));
			}
			options["region"] = Value(region);
		}
	}

	auto it = config.find("s3.path-style-access");
	if (it != config.end()) {
		bool path_style;
		if (it->second == "true") {
			path_style = true;
		} else if (it->second == "false") {
			path_style = false;
		} else {
			THROW_SQL_ERROR(
			    ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
			    ERR_MSG("Unexpected value ('", it->second, "') for 's3.path-style-access' in 'config' property"));
		}

		options["use_ssl"] = Value(!path_style);
		if (path_style) {
			options["url_style"] = "path";
		}
	}

	auto endpoint_it = options.find("endpoint");
	if (endpoint_it == options.end()) {
		return;
	}
	auto endpoint = endpoint_it->second.ToString();
	if (absl::StartsWith(endpoint, "http://")) {
		endpoint = endpoint.substr(7, std::string::npos);
	}
	if (absl::StartsWith(endpoint, "https://")) {
		endpoint = endpoint.substr(8, std::string::npos);
		// if there is an endpoint and the endpoiont has https, use ssl.
		options["use_ssl"] = Value(true);
	}
	if (absl::EndsWith(endpoint, "/")) {
		endpoint = endpoint.substr(0, endpoint.size() - 1);
	}
	endpoint_it->second = endpoint;
}

IRCAPITableCredentials IcebergTable::GetVendedCredentials(ClientContext &context) const {
	return GetVendedCredentials(context, storage_credentials);
}

IRCAPITableCredentials
IcebergTable::GetVendedCredentials(ClientContext &context,
                                   const std::vector<rest_api_objects::StorageCredential> &storage_credentials) const {
	IRCAPITableCredentials result;
	auto schema_component = IRCPathComponent::NamespaceComponent(schema.namespace_items, catalog.namespace_separator);
	auto secret_base_name = absl::StrCat("__internal_ic_", catalog.GetName().GetIdentifierName(), "__",
	                                     schema_component.encoded, "__", SQLQuotedIdentifier::ToString(name));
	case_insensitive_map_t<Value> user_defaults;
	if (catalog.auth_handler->type == IcebergAuthorizationType::SIGV4) {
		auto &sigv4_auth = catalog.auth_handler->Cast<SIGV4Authorization>();
		auto catalog_credentials = IcebergCatalog::GetStorageSecret(context, sigv4_auth.secret);
		// start with the credentials needed for the catalog and overwrite information contained
		// in the vended credentials. We do it this way to maintain the region info from the catalog credentials
		if (catalog_credentials) {
			auto kv_secret = dynamic_cast<const KeyValueSecret &>(*catalog_credentials->secret);
			for (auto &option : kv_secret.secret_map) {
				// Ignore refresh info.
				// if the credentials are the same as for the catalog, then refreshing the catalog secret is enough
				// otherwise the vended credentials contain their own information for refreshing.
				if (option.first != "refresh_info" && option.first != "refresh" && option.first != "expiration_epoch") {
					user_defaults.emplace(option);
				}
			}
		}
		if (!sigv4_auth.sigv4_region.empty()) {
			user_defaults.emplace("region", Value(sigv4_auth.sigv4_region));
		}
	} else if (catalog.auth_handler->type == IcebergAuthorizationType::OAUTH2) {
		auto &oauth2_auth = catalog.auth_handler->Cast<OAuth2Authorization>();
		if (!oauth2_auth.default_region.empty()) {
			user_defaults["region"] = oauth2_auth.default_region;
		}
	}

	// Detect storage type from metadata location
	const auto &table_location = table_metadata.GetLocation();
	std::string storage_type = DetectStorageType(table_location);

	// Mapping from config key to a duckdb secret option
	case_insensitive_map_t<Value> config_options;
	//! TODO: apply the 'defaults' retrieved from the /v1/config endpoint
	config_options.insert(user_defaults.begin(), user_defaults.end());
	ParseConfigOptions(config, config_options, context, storage_type);

	//! If there is only one credential listed, we don't really care about the prefix,
	//! we can use the table_location instead.
	const bool ignore_credential_prefix = storage_credentials.size() == 1;
	for (idx_t index = 0; index < storage_credentials.size(); index++) {
		auto &credential = storage_credentials[index];

		//! Only use credentials whose prefix matches the storage type (e.g. "s3"),
		//! matching Iceberg Java S3FileIO behavior: filter(c -> c.prefix().startsWith(ROOT_PREFIX))
		if (!ignore_credential_prefix && !CredentialMatchesStorageType(credential.prefix, storage_type)) {
			continue;
		}

		CreateSecretInput create_secret_input;
		create_secret_input.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		create_secret_input.persist_type = SecretPersistType::TRANSACTION;

		//! A bare scheme name would score below any secret scoped to the full "scheme://" prefix, so
		//! widen it to that prefix: it stays the least specific credential, as in Java's S3FileIO
		const std::string scope_prefix =
		    absl::StrContains(credential.prefix, "://") ? credential.prefix : absl::StrCat(credential.prefix, "://");
		if (ignore_credential_prefix) {
			create_secret_input.scope.push_back(table_location);
		} else {
			create_secret_input.scope.push_back(scope_prefix);
			//! Also match paths whose scheme differs from the credential prefix
			//! (e.g. oss:// files with s3 credentials), equivalent to Java S3FileIO's
			//! ROOT_PREFIX fallback in clientForStoragePath()
			if (!absl::StartsWith(table_location, scope_prefix)) {
				create_secret_input.scope.push_back(table_location);
			}
		}
		create_secret_input.name = Identifier(absl::StrCat(secret_base_name, "__", index));

		create_secret_input.type = Identifier(storage_type);
		create_secret_input.provider = "config";
		create_secret_input.options = config_options;

		if (IcebergTableSecretProvider::SupportsStorageType(storage_type)) {
			create_secret_input.provider = IcebergTableSecretProvider::Provider();
			create_secret_input.options["refresh_info"] = IcebergTableSecretProvider::MakeRefreshInfo(
			    catalog.GetName().GetIdentifierName(), schema.name.GetIdentifierName(), name);
		}

		ParseConfigOptions(credential.config, create_secret_input.options, context, storage_type);
		//! TODO: apply the 'overrides' retrieved from the /v1/config endpoint
		result.storage_credentials.push_back(create_secret_input);
	}

	if (result.storage_credentials.empty() && !config_options.empty()) {
		//! Only create a secret out of the 'config' if there are no 'storage-credentials'
		result.config = std::make_unique<CreateSecretInput>();
		auto &config = *result.config;
		config.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		config.persist_type = SecretPersistType::TRANSACTION;

		//! TODO: apply the 'overrides' retrieved from the /v1/config endpoint
		config.options = config_options;
		config.name = Identifier(secret_base_name);
		config.type = Identifier(storage_type);
		config.provider = "config";
		if (IcebergTableSecretProvider::SupportsStorageType(storage_type)) {
			config.provider = IcebergTableSecretProvider::Provider();
			config.options["refresh_info"] = IcebergTableSecretProvider::MakeRefreshInfo(
			    catalog.GetName().GetIdentifierName(), schema.name.GetIdentifierName(), name);
		}
	}

	return result;
}

bool IcebergTable::IsRenamed() const {
	return original_name != name;
}

optional_ptr<CatalogEntry> IcebergTable::CreateSchemaVersion(const IcebergTableSchema &table_schema) {
	CreateTableInfo info;
	info.SetTableName(Identifier(name));
	for (auto &col : table_schema.columns) {
		info.columns.AddColumn(col->GetColumnDefinition());
	}

	auto table_entry = std::make_unique<IcebergTableSchemaVersion>(*this, catalog, schema, info, table_schema.schema_id);
	if (!table_entry->internal) {
		table_entry->internal = schema.internal;
	}
	auto result = table_entry.get();
	if (result->name.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("IcebergTableSet::CreateEntry called with empty name"));
	}

	schema_versions.emplace(table_schema.schema_id, std::move(table_entry));
	return result;
}

idx_t IcebergTable::GetMaxSchemaId() {
	idx_t max_schema_id = 0;
	if (schema_versions.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("No schema versions found for table '", schema.name.GetIdentifierName(), ".", name, "'"));
	}
	for (auto &schema : schema_versions) {
		if (schema.first > max_schema_id) {
			max_schema_id = schema.first;
		}
	}
	return max_schema_id;
}

idx_t IcebergTable::GetNextPartitionSpecId() {
	idx_t max_partition_spec_id = table_metadata.default_spec_id;
	for (auto &partition_spec : table_metadata.GetPartitionSpecs()) {
		auto &partition_spec_id = partition_spec.first;
		if (partition_spec_id > max_partition_spec_id) {
			max_partition_spec_id = partition_spec_id;
		}
	}
	return max_partition_spec_id + 1;
}

idx_t IcebergTable::GetNextPartitionFieldId() {
	idx_t next_partition_field_id = 1000;
	if (table_metadata.HasLastPartitionId()) {
		next_partition_field_id = table_metadata.GetLastPartitionFieldId() + 1;
	}
	// Include specs added in this transaction, which are not yet reflected in last-partition-id.
	for (auto &entry : table_metadata.GetPartitionSpecs()) {
		for (auto &field : entry.second.fields) {
			next_partition_field_id = MaxValue<idx_t>(next_partition_field_id, field.partition_field_id + 1);
		}
	}
	return next_partition_field_id;
}

idx_t IcebergTable::GetNextSortOrderId() {
	idx_t max_sort_order_id = 0;
	if (table_metadata.default_sort_order_id.IsValid()) {
		max_sort_order_id = table_metadata.default_sort_order_id.GetIndex();
	}
	for (auto &sort_order : table_metadata.GetSortOrderSpecs()) {
		auto &sort_order_id = sort_order.first;
		if (sort_order_id > max_sort_order_id) {
			max_sort_order_id = sort_order_id;
		}
	}
	return max_sort_order_id + 1;
}

std::optional<int64_t> IcebergTable::GetExistingSpecId(IcebergPartitionSpec &spec) {
	for (auto &existing_spec : table_metadata.GetPartitionSpecs()) {
		if (spec.Equals(existing_spec.second)) {
			return existing_spec.first;
		}
	}
	return std::nullopt;
}

std::optional<int64_t> IcebergTable::GetExistingSortOrderId(IcebergSortOrder &spec) {
	for (auto &existing_sort_order : table_metadata.GetSortOrderSpecs()) {
		if (spec.Equals(existing_sort_order.second)) {
			return existing_sort_order.first;
		}
	}
	return std::nullopt;
}

IcebergPartitionSpec IcebergTable::BuildPartitionSpec(const std::vector<std::unique_ptr<ParsedExpression>> &partition_keys,
                                                      const IcebergTableSchema &schema, int32_t spec_id,
                                                      idx_t base_partition_field_id) {
	IcebergPartitionSpec new_spec(spec_id);

	for (auto &key : partition_keys) {
		std::vector<std::reference_wrapper<const IcebergColumnDefinition>> source_columns;
		auto transform = IcebergTransform::FromExpression(*key, schema, source_columns);
		if (source_columns.size() != 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Multi-argument transforms are not supported yet!"));
		}
		auto source_id = source_columns[0].get().id;
		auto column_name = source_columns[0].get().name;

		IcebergPartitionSpecField field;
		field.transform = transform;
		field.source_id = source_id;
		field.partition_field_id = base_partition_field_id + new_spec.fields.size();
		// transform field names cannot be the column name. Otherwise Lakekeeper complains
		field.SetPartitionSpecFieldName(column_name);
		new_spec.fields.push_back(std::move(field));
	}

	return new_spec;
}

IcebergSortOrder IcebergTable::BuildSortOrder(ClientContext &context, const std::vector<OrderByNode> &orders,
                                              const IcebergTableSchema &schema, int32_t sort_order_id) {
	IcebergSortOrder new_sort_order(sort_order_id);
	auto &config = DBConfig::GetConfig(context);

	for (auto &order : orders) {
		std::vector<std::reference_wrapper<const IcebergColumnDefinition>> source_columns;
		auto transform = IcebergTransform::FromExpression(*order.expression, schema, source_columns);
		if (source_columns.size() != 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Multi-argument transforms are not supported yet!"));
		}
		auto source_id = source_columns[0].get().id;

		auto direction = config.ResolveOrder(context, order.type);
		auto null_order = config.ResolveNullOrder(context, direction, order.null_order);

		IcebergSortOrderField field;
		field.source_id = source_id;
		field.transform = transform;
		field.direction = direction == OrderType::ASCENDING ? "asc" : "desc";
		field.null_order = null_order == OrderByNullType::NULLS_FIRST ? "nulls-first" : "nulls-last";
		new_sort_order.fields.push_back(std::move(field));
	}
	return new_sort_order;
}

IcebergSortOrder IcebergTable::BuildSortOrder(ClientContext &context,
                                              const std::vector<std::unique_ptr<ParsedExpression>> &sort_keys,
                                              const IcebergTableSchema &schema, int32_t sort_order_id) {
	std::vector<OrderByNode> orders;
	orders.reserve(sort_keys.size());
	for (auto &key : sort_keys) {
		orders.emplace_back(OrderType::ORDER_DEFAULT, OrderByNullType::ORDER_DEFAULT, key->Copy());
	}
	return BuildSortOrder(context, orders, schema, sort_order_id);
}

void IcebergTable::SetPartitionedBy(IcebergTransaction &transaction,
                                    const std::vector<std::unique_ptr<ParsedExpression>> &partition_keys,
                                    const IcebergTableSchema &schema) {
	auto base_partition_field_id = GetNextPartitionFieldId();
	auto new_spec_id = static_cast<int32_t>(GetNextPartitionSpecId());

	auto new_spec = BuildPartitionSpec(partition_keys, schema, new_spec_id, base_partition_field_id);
	// V2+ tracks partition field IDs across specs, allowing equivalent historical fields to reuse IDs.
	// V1 did not require explicit field IDs: they were assigned by position starting at 1000 in each spec.
	// Its evolution rules preserve positions (using void transforms for removed fields), so the reference
	// implementation does not recycle historical fields in V1.
	if (table_metadata.iceberg_version >= 2) {
		for (auto &field : new_spec.fields) {
			optional_ptr<const IcebergPartitionSpecField> existing_field;
			// Like Iceberg's BaseUpdatePartitionSpec.recycleOrCreatePartitionField, match the source
			// ID and complete transform (including parameters). SET PARTITIONED BY supplies no
			// explicit partition field name, so retain the historical name along with its ID.
			for (auto &entry : table_metadata.GetPartitionSpecs()) {
				for (auto &candidate : entry.second.fields) {
					if (candidate.Equals(field) &&
					    (!existing_field || candidate.partition_field_id < existing_field->partition_field_id)) {
						existing_field = candidate;
					}
				}
			}
			// Preserve active fields even when older writers assigned multiple IDs to the same transform.
			for (auto &candidate : table_metadata.GetLatestPartitionSpec().fields) {
				if (candidate.Equals(field)) {
					existing_field = candidate;
					break;
				}
			}
			if (existing_field) {
				field = *existing_field;
			} else {
				field.partition_field_id = base_partition_field_id++;
			}
		}
	}

	// if spec definition already exists in a previous spec definition, set it to that spec id
	// (some catalog may allow duplicate definitions, others not)
	auto existing_spec_id = GetExistingSpecId(new_spec);
	auto &transaction_data = GetOrCreateTransactionData(transaction);
	if (existing_spec_id) {
		table_metadata.default_spec_id = *existing_spec_id;
		transaction_data.TableSetDefaultSpec();
		return;
	}

	table_metadata.partition_specs.emplace(new_spec_id, std::move(new_spec));
	table_metadata.default_spec_id = new_spec_id;
	transaction_data.TableAddPartitionSpec();
	transaction_data.TableSetDefaultSpec();
}

void IcebergTable::SetSortedBy(IcebergTransaction &transaction, const std::vector<OrderByNode> &orders,
                               const IcebergTableSchema &schema, bool first_sort_spec) {
	idx_t new_sort_order_id = UNSORTED_SORT_ORDER_ID;
	if (!first_sort_spec && !orders.empty()) {
		new_sort_order_id = GetNextSortOrderId();
	}

	auto context = transaction.context.lock();
	auto new_sort_order = BuildSortOrder(*context, orders, schema, static_cast<int32_t>(new_sort_order_id));

	// if spec definition already exists in a previous spec definition, set it to that spec id
	// (some catalog may allow duplicate definitions, others not)
	auto existing_sort_order_id = GetExistingSortOrderId(new_sort_order);
	if (existing_sort_order_id) {
		table_metadata.default_sort_order_id = *existing_sort_order_id;
		if (!first_sort_spec) {
			auto &transaction_data = GetOrCreateTransactionData(transaction);
			transaction_data.TableSetDefaultSortOrder();
		}
		return;
	}

	table_metadata.sort_specs.emplace(new_sort_order_id, std::move(new_sort_order));
	table_metadata.default_sort_order_id = new_sort_order_id;
	if (!first_sort_spec) {
		auto &transaction_data = GetOrCreateTransactionData(transaction);
		transaction_data.TableAddSortOrder();
		transaction_data.TableSetDefaultSortOrder();
	}
}

optional_ptr<CatalogEntry> IcebergTable::GetSchemaVersion(optional_ptr<BoundAtClause> at) {
	if (table_metadata.snapshots.empty()) {
		return schema_versions[table_metadata.GetCurrentSchemaId()].get();
	}

	D_ASSERT(!schema_versions.empty());
	auto snapshot_lookup = IcebergSnapshotLookup::FromAtClause(at);
	auto snapshot_info = table_metadata.GetSnapshot(snapshot_lookup);

	int32_t schema_id;
	if (!snapshot_lookup.IsLatest() && snapshot_info.snapshot) {
		schema_id = snapshot_info.snapshot->GetSchemaId();
	} else {
		schema_id = table_metadata.GetCurrentSchemaId();
	}
	return schema_versions[schema_id].get();
}

static void AddHTTPSecretsToOptions(SecretEntry &http_secret_entry, case_insensitive_map_t<Value> &options) {
	auto http_kv_secret = dynamic_cast<const KeyValueSecret &>(*http_secret_entry.secret);

	options["http_proxy"] =
	    http_kv_secret.TryGetValue("http_proxy").IsNull() ? "" : http_kv_secret.TryGetValue("http_proxy").ToString();
	options["verify_ssl"] = http_kv_secret.TryGetValue("verify_ssl").IsNull()
	                            ? Value::BOOLEAN(true)
	                            : http_kv_secret.TryGetValue("verify_ssl").DefaultCastAs(LogicalType::BOOLEAN);
}

void IcebergTable::LoadCredentials(ClientContext &context) const {
	if (catalog.attach_options.access_mode != IRCAccessDelegationMode::VENDED_CREDENTIALS) {
		// assume secret already exists
		return;
	}
	LoadCredentials(context, GetVendedCredentials(context));
}

void IcebergTable::LoadCredentials(ClientContext &context, IRCAPITableCredentials table_credentials) const {
	auto &secret_manager = SecretManager::Get(context);

	auto &transaction = IcebergTransaction::Get(context, catalog);
	if (catalog.attach_options.access_mode != IRCAccessDelegationMode::VENDED_CREDENTIALS) {
		// assume secret already exists
		return;
	}
	// Get Credentials from IRC API
	auto &fs = FileSystem::GetFileSystem(context);
	auto metadata_path = table_metadata.GetMetadataPath(fs);

	auto http_secret_entry = IcebergTableSecretProvider::GetHTTPSecretForCatalog(context, catalog);

	if (!table_credentials.config) {
		for (auto &info : table_credentials.storage_credentials) {
			if (http_secret_entry) {
				IcebergTableSecretProvider::AddHTTPSecretsToOptions(*http_secret_entry, info.options);
			}
			(void)secret_manager.CreateSecret(context, info);
		}
		return;
	}

	auto &info = *table_credentials.config;
	D_ASSERT(info.scope.empty());
	auto data_path = table_metadata.table_properties.find("write.data.path");
	const std::string_view storage_scope = data_path != table_metadata.table_properties.end()
	                                           ? std::string_view {data_path->second}
	                                           : std::string_view {table_metadata.GetLocation()};
	if (!storage_scope.empty()) {
		info.scope.push_back(absl::StrCat(storage_scope, storage_scope.ends_with('/') ? "" : "/"));
	} else {
		std::string lc_storage_location = absl::AsciiStrToLower(metadata_path);
		size_t metadata_pos = lc_storage_location.find("metadata");
		if (metadata_pos != std::string::npos) {
			info.scope = {metadata_path.substr(0, metadata_pos)};
		} else {
			DUCKDB_LOG_DEBUG(context, "Creating Iceberg Table secret with no scope. Returned metadata location is %s",
			                 lc_storage_location);
		}
	}

	if (absl::StartsWith(catalog.base_uri, "glue")) {
		auto &sigv4 = catalog.auth_handler->Cast<SIGV4Authorization>();
		auto secret_entry = IcebergCatalog::GetStorageSecret(context, sigv4.secret);
		auto kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);

		//! Override the endpoint if 'glue' is the host of the catalog
		auto region = kv_secret.TryGetValue("region").ToString();
		info.options["endpoint"] = absl::StrCat("s3.", region, ".amazonaws.com");
	} else if (absl::StartsWith(catalog.base_uri, "s3tables")) {
		auto &sigv4 = catalog.auth_handler->Cast<SIGV4Authorization>();
		auto secret_entry = IcebergCatalog::GetStorageSecret(context, sigv4.secret);
		auto kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);

		//! Override all the options if 's3tables' is the host of the catalog
		const std::vector<std::string_view> substrings = absl::StrSplit(catalog.GetWarehouse(), ':', absl::SkipEmpty());
		D_ASSERT(substrings.size() == 6);
		auto region = substrings[3];
		auto endpoint = absl::StrCat("s3.", region, ".amazonaws.com");

		info.options = {{"key_id", kv_secret.TryGetValue("key_id").ToString()},
		                {"secret", kv_secret.TryGetValue("secret").ToString()},
		                {"session_token", kv_secret.TryGetValue("session_token").IsNull()
		                                      ? ""
		                                      : kv_secret.TryGetValue("session_token").ToString()},
		                {"region", region},
		                {"endpoint", endpoint}};
	}

	if (http_secret_entry) {
		IcebergTableSecretProvider::AddHTTPSecretsToOptions(*http_secret_entry, info.options);
	}

	(void)secret_manager.CreateSecret(context, info);
	// if there is no key_id, secret, token (S3/GCS) or account_name, connection_string (Azure) in the info,
	// log that vended credentials has not worked
	bool has_s3_creds = info.options.find("key_id") != info.options.end() ||
	                    info.options.find("secret") != info.options.end() ||
	                    info.options.find("token") != info.options.end();
	bool has_azure_creds = info.options.find("account_name") != info.options.end() ||
	                       info.options.find("connection_string") != info.options.end();
	bool has_gcs_creds = info.options.find("bearer_token") != info.options.end();
	if (!has_s3_creds && !has_azure_creds && !has_gcs_creds) {
		DUCKDB_LOG_DEBUG(context, "Failed to create valid secret from Vended Credentials for table '%s'", name);
	}
}

optional_ptr<CatalogEntry> IcebergTable::GetLatestSchema() {
	return GetSchemaVersion(nullptr);
}

std::string IcebergTable::GetTableKey(const IcebergCatalog &catalog, const std::vector<std::string> &namespace_items,
                                 const std::string &table_name) {
	if (namespace_items.empty()) {
		return table_name;
	}
	auto schema_component = IRCPathComponent::NamespaceComponent(namespace_items, catalog.namespace_separator);
	return absl::StrCat(schema_component.encoded, ".", table_name);
}

std::string IcebergTable::GetTableKey() const {
	return GetTableKey(catalog, schema.namespace_items, name);
}

bool IcebergTable::HasTransactionUpdates() const {
	if (!transaction_data) {
		return false;
	}
	auto &data = *transaction_data;
	if (!data.updates.empty()) {
		return true;
	}
	if (!data.requirements.empty()) {
		return true;
	}
	if (data.assert_schema_id) {
		return true;
	}
	return false;
}

void IcebergTable::RefreshFromCatalog(ClientContext &context) {
	auto publication = catalog.table_request_cache.BeginLoad(GetTableKey());
	ApplyRefreshResult(context, IRCAPI::GetTable(context, catalog, schema, name), *publication);
}

void IcebergTable::ApplyRefreshResult(ClientContext &context, IcebergLoadTableResult get_table_result,
                                      LoadTableCachePublication &publication) {
	if (get_table_result.error_) {
		throw HTTPException(absl::StrCat("GetTableInformation endpoint returned response code ",
		                                 magic_enum::enum_name(get_table_result.status_), " with message \"",
		                                 get_table_result.error_->_error.message, "\""));
	}
	auto &load_table_result = *get_table_result.result_;
	schema_versions.clear();
	dummy_entry.reset();
	InitializeFromCatalogResponse(context, load_table_result);
	initialization_source = nullptr;
	if (publication.TryPublish(std::move(get_table_result.result_))) {
		initialization_source = load_table_result;
	}
}

IcebergTable IcebergTable::Copy() const {
	auto clone = IcebergTable(catalog, schema, name, table_metadata.Copy());
	clone.config = config;
	clone.initialization_source = initialization_source;
	for (auto &credential : storage_credentials) {
		clone.storage_credentials.push_back(credential.Copy());
	}
	return clone;
}

IcebergTableMetadata IcebergTable::CreateMetadataFromLog(ClientContext &context, timestamp_ms_t transaction_start_ms,
                                                         timestamp_ms_t metadata_cutoff_ms) const {
	auto &log = table_metadata.metadata_log;

	optional_idx log_item_index;
	for (idx_t i = log.size(); i-- > 0;) {
		if (log[i].timestamp_ms <= metadata_cutoff_ms) {
			log_item_index = i;
			break;
		}
	}
	if (!log_item_index.IsValid()) {
		auto timestamp = duckdb::Cast::Operation<timestamp_ms_t, timestamp_t>(transaction_start_ms);
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
		                ERR_MSG("Cannot reconstruct table '", GetTableKey(), "' at the transaction start (",
		                        Timestamp::ToString(timestamp),
		                        ") because its metadata-log has no entry from that time or earlier, including the "
		                        "clock-skew allowance. Set iceberg_use_metadata_log = false to accept the latest table "
		                        "state resolved by this transaction instead"));
	}

	auto fs = std::make_shared<CachingFileSystemWrapper>(FileSystem::GetFileSystem(context), *context.db);
	auto &path = log[log_item_index.GetIndex()].metadata_file;
	auto parsed_metadata = IcebergTableMetadata::Parse(path, *fs, "");

	return IcebergTableMetadata::FromTableMetadata(parsed_metadata);
}

IcebergTable IcebergTable::Copy(IcebergTransaction &iceberg_transaction) const {
	auto locked_context = iceberg_transaction.context.lock();
	auto &context = *locked_context;

	auto ret = Copy();
	auto transaction_start_ms = IcebergUtils::GetTransactionStartTimeMS(context);
	auto clock_skew_ms = DEFAULT_METADATA_LOG_CLOCK_SKEW_MS;
	Value val;
	if (context.TryGetCurrentSetting(IcebergMetadataLogClockSkewMsSetting::Name, val) && !val.IsNull()) {
		clock_skew_ms = val.GetValue<int64_t>();
	}
	timestamp_ms_t metadata_cutoff_ms;
	if (!TryAddOperator::Operation(transaction_start_ms.value, clock_skew_ms, metadata_cutoff_ms.value)) {
		metadata_cutoff_ms.value = NumericLimits<int64_t>::Maximum();
	}

	if (table_metadata.last_updated_ms <= metadata_cutoff_ms) {
		return ret;
	}
	bool use_metadata_log = true;
	if (context.TryGetCurrentSetting("iceberg_use_metadata_log", val)) {
		if (!val.IsNull() && val.type().id() == LogicalTypeId::BOOLEAN) {
			use_metadata_log = val.GetValue<bool>();
		}
	}

	if (!use_metadata_log) {
		return ret;
	}
	if (table_metadata.metadata_log.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
		                ERR_MSG("Cannot reconstruct table '", GetTableKey(),
		                        "' at the transaction start because iceberg_use_metadata_log is enabled, but the table "
		                        "metadata does not contain a metadata-log. Set iceberg_use_metadata_log = false to "
		                        "accept the latest table state resolved by this transaction instead"));
	}

	LoadCredentials(context);
	ret.table_metadata = ret.CreateMetadataFromLog(context, transaction_start_ms, metadata_cutoff_ms);
	return ret;
}

void IcebergTable::InitSchemaVersions() {
	schema_versions.clear();
	auto &schemas = table_metadata.GetSchemas();
	schemas.ForEachSchema([&](const IcebergTableSchema &schema) { CreateSchemaVersion(schema); });
}

IcebergTable::IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const std::string &name,
                           IcebergTableMetadata metadata)
    : catalog(catalog), schema(schema), name(name), table_metadata(std::move(metadata)), original_name(name) {
}

IcebergTable::IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const std::string &name,
                           const rest_api_objects::LoadTableResult &load_table_result)
    : IcebergTable(catalog, schema, name, IcebergTableMetadata::FromTableMetadata(load_table_result.metadata)) {
	SetLoadTableResult(load_table_result);
}

std::shared_ptr<IcebergTable> IcebergTable::CreatePlaceholder(IcebergCatalog &catalog, IcebergSchemaEntry &schema,
                                                         const std::string &name) {
	return std::make_shared<IcebergTable>(catalog, schema, name, IcebergTableMetadata(IcebergTableMetadataSchemas {}));
}

IcebergTransactionData &IcebergTable::GetOrCreateTransactionData(IcebergTransaction &transaction) {
	absl::MutexLock guard(transaction.lock);
	if (!transaction_data) {
		auto context = transaction.context.lock();
		transaction_data = std::make_unique<IcebergTransactionData>(*context, transaction, *this);
	}
	return *transaction_data;
}

void IcebergTable::InitializeFromLoadTableResult(
    const rest_api_objects::LoadTableResult &load_table_result,
    optional_ptr<const rest_api_objects::TableMetadata> metadata_override) {
	table_metadata =
	    IcebergTableMetadata::FromTableMetadata(metadata_override ? *metadata_override : load_table_result.metadata);
	SetLoadTableResult(load_table_result);
	D_ASSERT(!table_metadata.GetSchemas().IsEmpty());
	InitSchemaVersions();
}

void IcebergTable::InitializeFromCatalogResponse(ClientContext &context,
                                                 const rest_api_objects::LoadTableResult &load_table_result) {
	//! Some catalogs (e.g. AWS Glue's Iceberg REST endpoint) reconstruct the response metadata from their own
	//! catalog state instead of returning the metadata file contents, which can lose nested field ids or
	//! properties such as 'schema.name-mapping.default'. With 'use_metadata_location', the file at
	//! 'metadata-location' is treated as authoritative instead. The IRC spec requires the embedded metadata to
	//! match the metadata file, so this deviates from the spec and only happens when the option is set.
	if (catalog.attach_options.use_metadata_location && load_table_result.metadata_location.has_value()) {
		auto &metadata_location = *load_table_result.metadata_location;
		std::unique_ptr<const rest_api_objects::TableMetadata> file_metadata;
		try {
			auto &fs = FileSystem::GetFileSystem(context);
			auto caching_fs = std::make_shared<CachingFileSystemWrapper>(fs, *context.db);
			file_metadata = std::make_unique<const rest_api_objects::TableMetadata>(
			    IcebergTableMetadata::Parse(metadata_location, *caching_fs, "none"));
		} catch (std::exception &ex) {
			DUCKDB_LOG(context, IcebergLogType,
			           "Could not load table metadata from metadata-location '%s': %s - falling back to the "
			           "metadata embedded in the catalog response",
			           metadata_location, ex.what());
		}
		if (file_metadata) {
			InitializeFromLoadTableResult(load_table_result, file_metadata.get());
			return;
		}
	}
	InitializeFromLoadTableResult(load_table_result);
}

void IcebergTable::SetLoadTableResult(const rest_api_objects::LoadTableResult &load_table_result) {
	initialization_source = load_table_result;
	if (auto &val = load_table_result.config) {
		config = *val;
	}
	storage_credentials.clear();

	if (auto &credentials = load_table_result.storage_credentials) {
		for (auto &credential : *credentials) {
			storage_credentials.push_back(credential.Copy());
		}
	}
}

} // namespace duckdb
