#include "iresearch/iceberg/catalog/rest/storage/authorization/sigv4.hpp"

#include "iresearch/main/client_context.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/main/setting_info.hpp"
#include "iresearch/common/types/value.hpp"

#include "iresearch/iceberg/catalog/rest/api/api_utils.hpp"
#include "iresearch/iceberg/catalog/rest/api/url_utils.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/sigv4_utils.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <mutex>

namespace duckdb {

namespace {

//! Detect the scheme from a host string, defaulting to HTTPS
bool DetectHttps(std::string_view host) {
	return !absl::StartsWithIgnoreCase(host, "http://");
}

} // namespace

SIGV4Authorization::SIGV4Authorization(AttachedDatabase &db)
    : IcebergAuthorization(db, IcebergAuthorizationType::SIGV4) {
}

std::unique_ptr<IcebergAuthorization> SIGV4Authorization::FromAttachOptions(AttachedDatabase &db,
                                                                       IcebergAttachOptions &input) {
	auto result = std::make_unique<SIGV4Authorization>(db);

	irs::containers::NodeHashMap<std::string, Value> remaining_options;
	for (auto &entry : input.options) {
		auto lower_name = absl::AsciiStrToLower(entry.first);
		if (lower_name == "secret") {
			if (!result->secret.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Duplicate 'secret' option detected!"));
			}
			result->secret = absl::AsciiStrToLower(entry.second.ToString());
		} else if (lower_name == "sigv4_service") {
			result->sigv4_service = entry.second.ToString();
		} else if (lower_name == "sigv4_region") {
			result->sigv4_region = entry.second.ToString();
		} else if (lower_name == "extra_http_headers") {
			// Parse extra_http_headers if provided directly in attach options
			IcebergAuthorization::ParseExtraHttpHeaders(entry.second, result->extra_http_headers);
		} else {
			remaining_options.emplace(std::move(entry));
		}
	}
	input.options = std::move(remaining_options);
	return std::move(result);
}

AWSInput SIGV4Authorization::CreateAWSInput(ClientContext &context, const IRCEndpointBuilder &endpoint_builder) {
	AWSInput aws_input;

	const auto &host = endpoint_builder.GetHost();
	aws_input.use_https = DetectHttps(host);
	const auto stripped_host = StripScheme(host);

	// AWS service and region: use explicit overrides if provided, otherwise parse from host
	if (!sigv4_service.empty()) {
		aws_input.service = sigv4_service;
	} else {
		aws_input.service = GetAwsService(stripped_host);
	}
	if (!sigv4_region.empty()) {
		aws_input.region = sigv4_region;
	} else {
		aws_input.region = GetAwsRegion(stripped_host);
	}

	// Host decomposition
	auto decomposed_host = DecomposeHost(stripped_host);
	aws_input.authority = decomposed_host.authority;

	aws_input.path_segments.reserve(decomposed_host.path_components.size() + endpoint_builder.path_components.size());
	for (const auto component : decomposed_host.path_components) {
		aws_input.path_segments.emplace_back(component);
	}
	for (auto &component : endpoint_builder.path_components) {
		aws_input.path_segments.push_back(component.raw);
	}
	for (auto &param : endpoint_builder.GetParams()) {
		aws_input.query_string_parameters.emplace_back(param.first, param.second.raw);
	}

	MaybeRefreshSecret(context);

	auto secret_entry = IcebergCatalog::GetStorageSecret(context, secret);
	auto kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);
	aws_input.key_id = kv_secret.secret_map["key_id"].GetValue<std::string>();
	aws_input.secret = kv_secret.secret_map["secret"].GetValue<std::string>();
	aws_input.session_token =
	    kv_secret.secret_map["session_token"].IsNull() ? "" : kv_secret.secret_map["session_token"].GetValue<std::string>();

	return aws_input;
}

namespace {

//! Test hook mirroring OAuth2Authorization::IsTokenExpiredUnlocked, so a test can observe a
//! refresh without waiting out the interval.
bool ForceExpiry(ClientContext &context) {
	Value force_expiry_val;
	if (context.TryGetCurrentSetting("iceberg_test_force_token_expiry", force_expiry_val)) {
		return !force_expiry_val.IsNull() && force_expiry_val.type().id() == LogicalTypeId::BOOLEAN &&
		       force_expiry_val.GetValue<bool>();
	}
	return false;
}

} // namespace

void SIGV4Authorization::MaybeRefreshSecret(ClientContext &context) {
	if (!refresh_mutex.try_lock()) {
		// Another thread is already refreshing, proceed with the current credentials
		return;
	}
	std::lock_guard<absl::Mutex> guard(refresh_mutex, std::adopt_lock);

	if (!ForceExpiry(context)) {
		auto elapsed =
		    std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - last_refresh_time)
		        .count();
		if (elapsed < REFRESH_INTERVAL_SECONDS) {
			return;
		}
	}

	auto secret_entry = IcebergCatalog::GetStorageSecret(context, secret);
	const auto &kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);
	Value refresh_info;
	if (!kv_secret.TryGetValue("refresh_info", refresh_info)) {
		// Static credentials, nothing to refresh
		last_refresh_time = std::chrono::steady_clock::now();
		return;
	}

	// refresh_info holds the named parameters the secret was created with (stored by the aws
	// extension when refresh='auto'). Replaying them re-runs the credential chain provider,
	// which fetches a fresh token.
	CreateSecretInput refresh_input;
	refresh_input.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	refresh_input.persist_type = SecretPersistType::TEMPORARY;
	refresh_input.type = kv_secret.GetType();
	refresh_input.name = kv_secret.GetName();
	refresh_input.provider = kv_secret.GetProvider();
	refresh_input.storage_type = Identifier(secret_entry->storage_mode);
	refresh_input.scope = kv_secret.GetScope();

	auto child_count = StructType::GetChildCount(refresh_info.type());
	auto children = StructValue::GetChildren(refresh_info);
	for (idx_t i = 0; i < child_count; i++) {
		auto &key = StructType::GetChildName(refresh_info.type(), i);
		refresh_input.options[key.GetIdentifierName()] = children[i];
	}

	try {
		auto &secret_manager = context.db->GetSecretManager();
		(void)secret_manager.CreateSecret(context, refresh_input);
		last_refresh_time = std::chrono::steady_clock::now();
	} catch (std::exception &ex) {
		// Leave last_refresh_time alone so the next call retries with the same credentials.
		DUCKDB_LOG_DEBUG(context, "Iceberg SigV4 secret '%s' was not updated, refresh failed: %s",
		                 refresh_input.name.GetIdentifierName(), ex.what());
	}
}

std::unique_ptr<HTTPResponse> SIGV4Authorization::Request(RequestType request_type, ClientContext &context,
                                                     const IRCEndpointBuilder &endpoint_builder, HTTPHeaders &headers,
                                                     const std::string &data) {
	// Note: For SIGV4, custom headers should be added BEFORE signing so they're included in the signature
	// Merge extra HTTP headers first
	for (auto &entry : extra_http_headers) {
		headers.Insert(entry.first, entry.second);
	}

	auto aws_input = CreateAWSInput(context, endpoint_builder);
	return aws_input.Request(request_type, context, headers, data);
}

} // namespace duckdb
