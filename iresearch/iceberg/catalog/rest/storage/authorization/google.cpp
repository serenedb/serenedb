#include "iresearch/iceberg/catalog/rest/storage/authorization/google.hpp"

#include "iresearch/cloud/gcp/credentials.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/http/settings.hpp"
#include "iresearch/main/client_context_file_opener.hpp"

#include "iresearch/iceberg/catalog/rest/api/api_utils.hpp"
#include <absl/strings/str_replace.h>

namespace duckdb {

namespace {

constexpr const char *NO_CREDENTIALS =
    "No Google credentials found: give the secret 'client_email' and 'private_key' from a service account key, set "
    "GOOGLE_APPLICATION_CREDENTIALS, run 'gcloud auth application-default login', or run on Google Cloud";

const case_insensitive_map_view_t<LogicalType> &GoogleSecretOptions() {
	static const case_insensitive_map_view_t<LogicalType> options {
	    {"client_email", LogicalType::VARCHAR},
	    {"private_key", LogicalType::VARCHAR},
	    {"private_key_id", LogicalType::VARCHAR},
	    {"token_uri", LogicalType::VARCHAR},
	    {"oauth2_scope", LogicalType::VARCHAR},
	    {"uri", LogicalType::VARCHAR},
	    {"extra_http_headers", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)}};
	return options;
}

std::string Text(const KeyValueSecret &secret, const char *key) {
	auto value = secret.TryGetValue(key);
	return value.IsNull() ? std::string() : value.ToString();
}

std::shared_ptr<irs::cloud::TokenSource> TokenSource(ClientContext &context, const KeyValueSecret &secret) {
	auto scope = absl::StrReplaceAll(Text(secret, "oauth2_scope"), {{",", " "}});
	if (scope.empty()) {
		scope = irs::gcp::kScope;
	}
	irs::gcp::ServiceAccountKey key {.email = Text(secret, "client_email"),
	                                 .private_key = Text(secret, "private_key"),
	                                 .private_key_id = Text(secret, "private_key_id"),
	                                 .token_uri = Text(secret, "token_uri")};
	ClientContextFileOpener opener(context);
	FileOpenerInfo info {key.token_uri.empty() ? std::string(irs::gcp::kTokenUri) : key.token_uri};
	auto options = irs::http::ReadOptions(&opener, &info);
	if (key.email.empty() && key.private_key.empty()) {
		if (!key.token_uri.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("'token_uri' belongs to a service account key: give 'client_email' and "
			                        "'private_key' too, or leave all three out to use the application default "
			                        "credentials"));
		}
		return irs::gcp::Default(scope, options.proxy);
	}
	if (key.email.empty() || key.private_key.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Google service-account credentials require both 'client_email' and 'private_key'. "
		                        "Provide both (from the service-account key file), or neither to use the application "
		                        "default credentials"));
	}
	return irs::gcp::FromKey(std::move(key), scope, options);
}

} // namespace

GoogleAuthorization::GoogleAuthorization(AttachedDatabase &db, std::shared_ptr<irs::cloud::TokenSource> source_p)
    : OAuth2Authorization(db, nullptr, "", ""), source(std::move(source_p)) {
}

std::unique_ptr<BaseSecret> GoogleAuthorization::CreateCatalogSecretFunction(ClientContext &context,
                                                                        CreateSecretInput &input) {
	std::vector<std::string> prefix_paths;
	auto result = std::make_unique<KeyValueSecret>(prefix_paths, "iceberg", "google", input.name);
	result->redact_keys = {"private_key"};

	auto &accepted_parameters = GoogleSecretOptions();
	for (const auto &named_param : input.options) {
		auto &param_name = named_param.first;
		if (!accepted_parameters.count(param_name)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Unknown named parameter passed to CreateGoogleSecretFunction: ", param_name));
		}
		if (absl::EqualsIgnoreCase(param_name, "extra_http_headers")) {
			result->secret_map[Identifier(param_name)] = named_param.second;
		} else if (absl::EqualsIgnoreCase(param_name, "private_key")) {
			result->secret_map[Identifier(param_name)] =
			    absl::StrReplaceAll(named_param.second.ToString(), {{"\\n", "\n"}});
		} else {
			result->secret_map[Identifier(param_name)] = named_param.second.ToString();
		}
	}
	if (!TokenSource(context, *result)->Current()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION), ERR_MSG(NO_CREDENTIALS));
	}
	return std::move(result);
}

void GoogleAuthorization::SetCatalogSecretParameters(CreateSecretFunction &function) {
	for (auto &option : GoogleSecretOptions()) {
		function.named_parameters[Identifier(option.first)] = option.second;
	}
}

std::unique_ptr<GoogleAuthorization> GoogleAuthorization::FromSecret(AttachedDatabase &db, ClientContext &context,
                                                                const KeyValueSecret &secret) {
	auto result = std::make_unique<GoogleAuthorization>(db, TokenSource(context, secret));
	IcebergAuthorization::ParseExtraHttpHeaders(secret.TryGetValue("extra_http_headers"), result->extra_http_headers);
	return result;
}

irs::http::Response GoogleAuthorization::Request(irs::http::Method method, ClientContext &context,
                                                 const IRCEndpointBuilder &endpoint_builder,
                                                 irs::http::HeaderMap &headers, const std::string &data) {
	for (auto &entry : extra_http_headers) {
		headers.Insert(entry.first, entry.second);
	}
	auto token = source->Current();
	if (!token) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION), ERR_MSG(NO_CREDENTIALS));
	}
	headers.Set("Authorization", "Bearer " + token->value);
	auto response = APIUtils::Request(method, context, endpoint_builder, headers, data);
	if (response.status == 401) {
		auto fresh = source->Refresh(token.get());
		if (fresh && fresh->value != token->value) {
			headers.Set("Authorization", "Bearer " + fresh->value);
			response = APIUtils::Request(method, context, endpoint_builder, headers, data);
		}
	}
	return response;
}

} // namespace duckdb
