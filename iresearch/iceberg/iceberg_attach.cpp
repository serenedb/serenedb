#include "iresearch/iceberg/iceberg_attach.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"

#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/oauth2.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/sigv4.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/none.hpp"
#include "iresearch/logging/logger.hpp"
#include "re2/re2.h"

#include <absl/base/attributes.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

namespace duckdb {

namespace {

static IcebergEndpointType EndpointTypeFromString(const std::string &input) {
	D_ASSERT(absl::AsciiStrToLower(input) == input);

	static const case_insensitive_map_t<IcebergEndpointType> mapping {{"glue", IcebergEndpointType::AWS_GLUE},
	                                                                  {"s3_tables", IcebergEndpointType::AWS_S3TABLES}};

	if (const auto it = mapping.find(input); it != mapping.end()) {
		return it->second;
	}
	std::set<std::string_view> options;
	for (auto &entry : mapping) {
		options.insert(entry.first);
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
	                ERR_MSG("Unrecognized 'endpoint_type' (", input,
	                        "), accepted options are: ", absl::StrJoin(options, ", ")));
}

static void S3OrGlueAttachInternal(IcebergAttachOptions &input, std::string_view service, std::string_view region) {
	if (input.authorization_type != IcebergAuthorizationType::INVALID) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("'endpoint_type' can not be combined with 'authorization_type'"));
	}

	input.authorization_type = IcebergAuthorizationType::SIGV4;
	if (input.catalog_uri.empty()) {
		input.catalog_uri = absl::StrCat(service, ".", region, ".amazonaws.com/iceberg");
	} else {
		input.options.emplace("sigv4_service", Value(service));
		input.options.emplace("sigv4_region", Value(region));
	}
}

namespace {

struct ParsedARN {
public:
	ParsedARN(std::string_view arn ABSL_ATTRIBUTE_LIFETIME_BOUND) {
		idx_t section = 0;
		for (const auto part : absl::StrSplit(arn, absl::MaxSplits(':', 5))) {
			sections[section++] = part;
		}
		if (section < sections.size() || sections[0] != "arn") {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Expected an AWS ARN of the form "
			                        "'arn:<partition>:<service>:<region>:<account-id>[:<resource>]', got '",
			                        arn, "'"));
		}
		if (Partition().empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Invalid PARTITION Section of ARN: '", Partition(), "'"));
		}
		if (Service().empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Invalid SERVICE Section of ARN: '", Service(), "'"));
		}
		if (Resource().empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Invalid RESOURCE Section of ARN: '", Resource(), "'"));
		}
	}

public:
	std::string_view Partition() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
		return sections[1];
	}
	std::string_view Service() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
		return sections[2];
	}
	std::string_view Region() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
		return sections[3];
	}
	std::string_view AccountID() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
		return sections[4];
	}
	std::string_view Resource() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
		return sections[5];
	}

private:
	std::array<std::string_view, 6> sections;
};

} // namespace

static void S3TablesAttach(IcebergAttachOptions &input) {
	ParsedARN arn(input.warehouse);

	// Populate sigv4_region so it can be used as a fallback region when creating storage secrets
	const auto region = arn.Region();
	if (region.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Can't ATTACH to S3Tables with an ARN(", input.warehouse,
		                        ") that has an empty REGION section"));
	}
	input.options.emplace("sigv4_region", Value(region));
	S3OrGlueAttachInternal(input, "s3tables", region);
}

static bool SanityCheckGlueWarehouse(const std::string &warehouse) {
	// See: https://docs.aws.amazon.com/glue/latest/dg/connect-glu-iceberg-rest.html#prefix-catalog-path-parameters

	duckdb_re2::RE2::Options options;
	options.set_thread_safe(false);
	const duckdb_re2::RE2 pattern(":"                    // Default catalog ":" in current account
	                              "|\\d{12}"             // Default catalog in a specific account
	                              "|\\d{12}:[^:/]+"      // Specific catalog in a specific account
	                              "|[^:]+/[^:]+"         // Nested catalog in the current account
	                              "|\\d{12}:[^/]+/[^:]+", // Nested catalog in a specific account
	                              options);
	if (duckdb_re2::RE2::FullMatch(warehouse, pattern)) {
		return true;
	}

	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
	                ERR_MSG("Invalid Glue Catalog Format: '", warehouse,
	                        "'. Expected format: ':', '12-digit account ID', 'catalog1/catalog2', or '12-digit "
	                        "accountId:catalog1/catalog2'."));
}

static void GlueAttach(ClientContext &context, IcebergAttachOptions &input) {
	SanityCheckGlueWarehouse(input.warehouse);

	std::string secret;
	auto secret_it = input.options.find("secret");
	if (secret_it != input.options.end()) {
		secret = secret_it->second.ToString();
	}

	// look up any s3 secret

	// if there is no secret, an error will be thrown
	auto secret_entry = IcebergCatalog::GetStorageSecret(context, secret);
	auto kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);
	auto region = kv_secret.TryGetValue("region");

	if (region.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Assumed catalog secret '", secret_entry->secret->GetName().GetIdentifierName(),
		                        "' for catalog '", input.name, "' does not have a region"));
	}
	S3OrGlueAttachInternal(input, "glue", region.ToString());
}

static void SetAWSCatalogOptions(IcebergAttachOptions &attach_options, case_insensitive_set_t &set_by_attach_options) {
	if (set_by_attach_options.find("remove_files_on_delete") == set_by_attach_options.end()) {
		attach_options.remove_files_on_delete = false;
	}
	if (set_by_attach_options.find("stage_create_tables") == set_by_attach_options.end()) {
		attach_options.stage_create_tables = false;
	}
	if (set_by_attach_options.find("purge_requested") == set_by_attach_options.end()) {
		attach_options.purge_requested = true;
	}
}

} // namespace

irs::containers::NodeHashMap<std::string, Value> NormalizeIcebergAttachOptions(const irs::containers::NodeHashMap<std::string, Value> &options) {
	irs::containers::NodeHashMap<std::string, Value> result;
	for (const auto &entry : options) {
		auto name = absl::AsciiStrToLower(entry.first);
		if (name == "endpoint") {
			name = "uri";
		}
		if (!result.emplace(name, entry.second).second) {
			if (name == "uri") {
				THROW_SQL_ERROR(
				    ERR_CODE(ERRCODE_SYNTAX_ERROR),
				    ERR_MSG("Both 'uri' and deprecated 'endpoint' were provided for Iceberg attach; use only 'uri'"));
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Duplicate Iceberg attach option '", name, "'"));
		}
	}
	return result;
}

std::unique_ptr<Catalog> IcebergAttach::Attach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext &context,
                                          AttachedDatabase &db, const std::string &name, AttachInfo &info,
                                          AttachOptions &options) {
	IcebergAttachOptions attach_options;
	attach_options.warehouse = info.path;
	attach_options.name = name;

	// check if we have a secret provided
	std::optional<Identifier> default_schema;
	std::string endpoint_type_string;
	std::string authorization_type_string;
	std::string access_mode_string;
	case_insensitive_set_t set_by_attach_options;
	bool used_legacy_endpoint = false;
	for (const auto &entry : info.options) {
		used_legacy_endpoint |= absl::EqualsIgnoreCase(entry.first, "endpoint");
	}
	auto normalized_options = NormalizeIcebergAttachOptions(info.options);
	//! First handle generic attach options
	for (auto &entry : normalized_options) {
		auto &lower_name = entry.first;
		auto &argument = entry.second;
		if (lower_name == "type" || lower_name == "read_only") {
			continue;
		}

		if (lower_name == "endpoint_type") {
			endpoint_type_string = absl::AsciiStrToLower(argument.ToString());
		} else if (lower_name == "authorization_type") {
			authorization_type_string = absl::AsciiStrToLower(argument.ToString());
		} else if (lower_name == "access_delegation_mode") {
			access_mode_string = absl::AsciiStrToLower(argument.ToString());
		} else if (lower_name == "uri") {
			attach_options.catalog_uri = argument.ToString();
		} else if (lower_name == "stage_create_tables") {
			auto result = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
			attach_options.stage_create_tables = result;
			set_by_attach_options.insert("stage_create_tables");
		} else if (lower_name == "disable_multi_table_commit") {
			attach_options.disable_multi_table_commit = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "skip_create_table_metadata_updates") {
			attach_options.skip_create_table_metadata_updates =
			    argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "remove_files_on_delete") {
			attach_options.remove_files_on_delete = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
			set_by_attach_options.insert("remove_files_on_delete");
		} else if (lower_name == "support_nested_namespaces") {
			attach_options.support_nested_namespaces = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
			set_by_attach_options.insert("support_nested_namespaces");
		} else if (lower_name == "purge_requested") {
			attach_options.purge_requested = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
			set_by_attach_options.insert("purge_requested");
		} else if (lower_name == "default_table_location_from_namespace") {
			attach_options.default_table_location_from_namespace =
			    argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
			set_by_attach_options.insert("default_table_location_from_namespace");
		} else if (lower_name == "use_metadata_location") {
			attach_options.use_metadata_location = entry.second.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "table_resolution") {
			auto value = absl::AsciiStrToLower(argument.ToString());
			if (value == "lazy") {
				attach_options.table_resolution = IcebergTableResolution::LAZY;
			} else if (value == "eager") {
				attach_options.table_resolution = IcebergTableResolution::EAGER;
			} else {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("Unrecognized 'table_resolution' (", value, "), accepted options are: lazy, eager"));
			}
		} else if (lower_name == "default_schema") {
			if (argument.IsNull()) {
				default_schema = std::nullopt;
				continue;
			}
			auto schema_name = argument.ToString();
			if (schema_name.empty()) {
				default_schema = std::nullopt;
				continue;
			}
			default_schema = Identifier(schema_name);
		} else if (lower_name == "encode_entire_prefix") {
			attach_options.encode_entire_prefix = true;
		} else if (lower_name == "max_table_staleness") {
			auto interval_option = argument.DefaultCastAs(LogicalType::INTERVAL);
			auto interval_value = interval_option.GetValue<interval_t>();
			int64_t interval_in_micros = 0;
			if (!Interval::TryGetMicro(interval_value, interval_in_micros)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
				                ERR_MSG("Could not get interval information from ", interval_option.ToString()));
			}
			attach_options.max_table_staleness_micros = interval_in_micros;
		} else {
			attach_options.options.emplace(std::move(entry));
		}
	}
	if (used_legacy_endpoint) {
		context.WarnUser("The Iceberg attach option 'endpoint' is deprecated; use 'uri' instead");
	}
	StringUtil::RTrim(attach_options.catalog_uri, "/");
	IcebergEndpointType endpoint_type = IcebergEndpointType::INVALID;
	//! Then check any if the 'endpoint_type' is set, for any well known catalogs
	if (!endpoint_type_string.empty()) {
		endpoint_type = EndpointTypeFromString(endpoint_type_string);
		switch (endpoint_type) {
		case IcebergEndpointType::AWS_GLUE: {
			GlueAttach(context, attach_options);
			endpoint_type = IcebergEndpointType::AWS_GLUE;
			SetAWSCatalogOptions(attach_options, set_by_attach_options);
			break;
		}
		case IcebergEndpointType::AWS_S3TABLES: {
			S3TablesAttach(attach_options);
			endpoint_type = IcebergEndpointType::AWS_S3TABLES;
			SetAWSCatalogOptions(attach_options, set_by_attach_options);
			break;
		}
		default:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Endpoint type (", endpoint_type_string, ") not implemented"));
		}
	}

	//! Then check the authorization type
	if (!authorization_type_string.empty()) {
		if (attach_options.authorization_type != IcebergAuthorizationType::INVALID) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("'authorization_type' can not be combined with 'endpoint_type'"));
		}
		attach_options.authorization_type = IcebergAuthorization::TypeFromString(authorization_type_string);
	}
	if (!access_mode_string.empty()) {
		if (access_mode_string == "vended_credentials") {
			attach_options.access_mode = IRCAccessDelegationMode::VENDED_CREDENTIALS;
		} else if (access_mode_string == "none") {
			attach_options.access_mode = IRCAccessDelegationMode::NONE;
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Unrecognized access mode '", access_mode_string,
			                        "'. Supported options are 'vended_credentials' and 'none'"));
		}
	}
	if (attach_options.authorization_type == IcebergAuthorizationType::INVALID) {
		attach_options.authorization_type = IcebergAuthorizationType::OAUTH2;
	}

	//! Finally, create the auth_handler class from the authorization_type and the remaining options
	std::unique_ptr<IcebergAuthorization> auth_handler;
	switch (attach_options.authorization_type) {
	case IcebergAuthorizationType::OAUTH2: {
		auth_handler = OAuth2Authorization::FromAttachOptions(db, context, attach_options);
		break;
	}
	case IcebergAuthorizationType::SIGV4: {
		auth_handler = SIGV4Authorization::FromAttachOptions(db, attach_options);
		break;
	}
	case IcebergAuthorizationType::NONE: {
		auth_handler = NoneAuthorization::FromAttachOptions(db, attach_options);
		break;
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Authorization Type (", authorization_type_string, ") not implemented"));
	}

	//! We throw if there are any additional options not handled by previous steps
	if (!attach_options.options.empty()) {
		std::set<std::string_view> unrecognized_options;
		for (auto &entry : attach_options.options) {
			unrecognized_options.insert(entry.first);
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_INVALID_OPTION_NAME),
		                ERR_MSG("Unhandled options found: ", absl::StrJoin(unrecognized_options, ", ")));
	}

	// The URI can be supplied by an ICEBERG secret during authorization setup.
	StringUtil::RTrim(attach_options.catalog_uri, "/");
	if (attach_options.catalog_uri.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Missing 'uri' option for Iceberg attach"));
	}

	D_ASSERT(auth_handler);
	auto catalog =
	    std::make_unique<IcebergCatalog>(db, options.access_mode, std::move(auth_handler), attach_options, default_schema);
	//! Remember the normalized attach options so that a later ATTACH OR REPLACE can detect when they change.
	catalog->SetAttachOptions(options.options);
	catalog->GetConfig(context, endpoint_type);
	if (default_schema && !IRCAPI::VerifySchemaExistence(context, *catalog, default_schema->GetIdentifierName())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
		                ERR_MSG("default_schema '", default_schema->GetIdentifierName(),
		                        "' does not exist. ATTACH with no DEFAULT_SCHEMA to successfully attach"));
	}
	return std::move(catalog);
}

} // namespace duckdb
