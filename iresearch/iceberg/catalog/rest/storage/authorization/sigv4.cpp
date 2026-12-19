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
#include "iresearch/httpfs/secrets.hpp"
#include "iresearch/utils/containers/reserve.hpp"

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
				throw InvalidInputException("Duplicate 'secret' option detected!");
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
	irs::containers::ReserveMore(aws_input.query_string_parameters, endpoint_builder.GetParams().size());
	for (auto &param : endpoint_builder.GetParams()) {
		aws_input.query_string_parameters.emplace_back(param.first, param.second.raw);
	}

	auto secret_entry = CurrentSecret(context);
	const auto &kv_secret = secret_entry->secret->Cast<KeyValueSecret>();
	auto text = [&](const char *key) {
		auto value = kv_secret.TryGetValue(key);
		return value.IsNull() ? std::string() : value.ToString();
	};
	aws_input.key_id = text("key_id");
	aws_input.secret = text("secret");
	aws_input.session_token = text("session_token");

	return aws_input;
}

std::unique_ptr<SecretEntry> SIGV4Authorization::CurrentSecret(ClientContext &context) const {
	auto entry = IcebergCatalog::GetStorageSecret(context, secret);
	if (!irs::httpfs::Expiring(entry->secret->Cast<KeyValueSecret>())) {
		return entry;
	}
	absl::MutexLock lock {&irs::httpfs::SecretRefreshMutex()};
	entry = IcebergCatalog::GetStorageSecret(context, secret);
	if (irs::httpfs::Expiring(entry->secret->Cast<KeyValueSecret>()) && irs::httpfs::RefreshSecret(context, *entry)) {
		entry = IcebergCatalog::GetStorageSecret(context, secret);
	}
	return entry;
}

irs::http::Response SIGV4Authorization::Request(irs::http::Method method, ClientContext &context,
                                                     const IRCEndpointBuilder &endpoint_builder, irs::http::HeaderMap &headers,
                                                     const std::string &data) {
	// Note: For SIGV4, custom headers should be added BEFORE signing so they're included in the signature
	// Merge extra HTTP headers first
	for (auto &entry : extra_http_headers) {
		headers.Insert(entry.first, entry.second);
	}

	auto aws_input = CreateAWSInput(context, endpoint_builder);
	return aws_input.Request(method, context, headers, data);
}

} // namespace duckdb
