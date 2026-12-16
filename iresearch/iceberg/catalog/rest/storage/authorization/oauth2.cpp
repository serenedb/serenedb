#include "iresearch/iceberg/catalog/rest/storage/authorization/oauth2.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/google.hpp"

#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/common/types/blob.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/json_document.hpp"
#include "iresearch/main/config.hpp"

#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/iceberg_logging.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/api/api_utils.hpp"

#include "iresearch/iceberg/rest_catalog/objects/oauth_token_response.hpp"
#include "iresearch/iceberg/rest_catalog/objects/oauth_error.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <chrono>

namespace duckdb {

namespace {

//! NOTE: We sadly don't receive the CreateSecretFunction or some other context to deduplicate the recognized options
//! So we use this to deduplicate it instead
static const case_insensitive_map_t<LogicalType> &IcebergSecretOptions() {
	static const case_insensitive_map_t<LogicalType> options {
	    {"client_id", LogicalType::VARCHAR},
	    {"client_secret", LogicalType::VARCHAR},
	    {"uri", LogicalType::VARCHAR},
	    {"endpoint", LogicalType::VARCHAR},
	    {"token", LogicalType::VARCHAR},
	    {"refresh_token", LogicalType::VARCHAR},
	    {"expires_in", LogicalType::INTEGER},
	    {"oauth2_scope", LogicalType::VARCHAR},
	    {"oauth2_server_uri", LogicalType::VARCHAR},
	    {"oauth2_grant_type", LogicalType::VARCHAR},
	    {"extra_http_headers", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)}};
	return options;
}

} // namespace

OAuth2Authorization::OAuth2Authorization(AttachedDatabase &db, std::unique_ptr<const OAuth2Credentials> credentials,
                                         const std::string &uri, const std::string &scope, const std::string &default_region)
    : IcebergAuthorization(db, IcebergAuthorizationType::OAUTH2), uri(uri), scope(scope),
      default_region(default_region), credentials(std::move(credentials)) {
}

namespace {

static std::unique_ptr<OAuth2Credentials> ExtractOAuth2CredentialsFromSecret(const KeyValueSecret &secret) {
	// Extra headers are forwarded to the OAuth2 token endpoint as well, not just to catalog requests (issue #978).
	irs::containers::NodeHashMap<std::string, std::string> extra_http_headers;
	IcebergAuthorization::ParseExtraHttpHeaders(secret.TryGetValue("extra_http_headers"), extra_http_headers);

	auto client_id = secret.TryGetValue("client_id");
	auto client_secret = secret.TryGetValue("client_secret");
	std::unique_ptr<ClientCredentials> client;
	if (!client_id.IsNull() && !client_secret.IsNull()) {
		client = std::make_unique<ClientCredentials>(client_id.ToString(), client_secret.ToString());
	}
	auto refresh_token = secret.TryGetValue("refresh_token");
	if (!refresh_token.IsNull()) {
		if (!client) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Refresh-token credentials require both 'client_id' and 'client_secret'"));
		}
		auto refresh_credentials = std::make_unique<RefreshTokenCredentials>(*client, refresh_token.ToString());
		refresh_credentials->extra_http_headers = extra_http_headers;
		return std::move(refresh_credentials);
	}
	auto grant_type = secret.TryGetValue("oauth2_grant_type");
	if (!grant_type.IsNull() && !grant_type.ToString().empty() &&
	    !absl::EqualsIgnoreCase(grant_type.ToString(), "client_credentials")) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Unsupported OAuth2 grant type '", grant_type.ToString(), "'"));
	}
	if (client) {
		client->extra_http_headers = extra_http_headers;
	}
	return std::move(client);
}

static const ClientCredentials &GetClientCredentials(const OAuth2Credentials &credentials) {
	switch (credentials.grant_type) {
	case OAuth2GrantType::CLIENT_CREDENTIALS:
		return credentials.Cast<ClientCredentials>();
	case OAuth2GrantType::REFRESH_TOKEN:
		return credentials.Cast<RefreshTokenCredentials>().client_credentials;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported OAuth2 credentials grant type"));
	}
}

//! Helper function to fetch OAuth2 token and parse full response (RFC 6749).
//! Relies on DuckDB's built-in HTTP retry infrastructure (RunRequestWithRetry) for transient errors.
static rest_api_objects::OAuthTokenResponse FetchOAuth2TokenResponse(ClientContext &context,
                                                                     const OAuth2Credentials &credentials,
                                                                     const std::string &uri, const std::string &scope) {
	std::string post_data;
	HTTPHeaders headers(*context.db);
	// Forward user-supplied headers (e.g. `Polaris-Realm` for multi-tenant Polaris catalogs, see
	// issue #978) before the service headers so the latter always take precedence.
	for (auto &entry : credentials.extra_http_headers) {
		headers.Insert(entry.first, entry.second);
	}
	headers.Insert("Content-Type", "application/x-www-form-urlencoded");

	switch (credentials.grant_type) {
	case OAuth2GrantType::CLIENT_CREDENTIALS: {
		auto &client = credentials.Cast<ClientCredentials>();
		post_data = absl::StrCat("grant_type=client_credentials&scope=", StringUtil::URLEncode(scope));
		auto basic_auth = absl::StrCat(client.client_id, ":", client.client_secret);
		string_t credentials_blob(basic_auth.data(), basic_auth.size());
		headers.Insert("Authorization", absl::StrCat("Basic ", Blob::ToBase64(credentials_blob)));
		break;
	}
	case OAuth2GrantType::REFRESH_TOKEN: {
		auto &refresh = credentials.Cast<RefreshTokenCredentials>();
		// Google requires client authentication in the POST body for refresh-token grants.
		// Omitting scope preserves the original grant's scopes.
		post_data = absl::StrCat(
		    "grant_type=refresh_token&refresh_token=", StringUtil::URLEncode(refresh.refresh_token),
		    "&client_id=", StringUtil::URLEncode(refresh.client_credentials.client_id),
		    "&client_secret=", StringUtil::URLEncode(refresh.client_credentials.client_secret),
		    scope.empty() ? "" : "&scope=", StringUtil::URLEncode(scope));
		break;
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported OAuth2 credentials grant type"));
	}

	std::unique_ptr<HTTPResponse> response;
	try {
		auto endpoint_builder = IRCEndpointBuilder::FromURL(uri);
		response = APIUtils::Request(RequestType::POST_REQUEST, context, endpoint_builder, headers, post_data);
	} catch (std::exception &ex) {
		// Only catch actual transport/network errors (not HTTP errors)
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
		                ERR_MSG("Could not get token from ", uri, ": ", ErrorData(ex).RawMessage()));
	}

	// Check HTTP status code
	if (response->status >= HTTPStatusCode::OK_200 && response->status < HTTPStatusCode::MultipleChoices_300) {
		// Success: Parse OAuthTokenResponse
		JSONParseError parse_error;
		auto doc = JSONDocument::TryParse(response->body.c_str(), response->body.size(), parse_error);
		if (!doc) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
			                ERR_MSG("Could not get token from ", uri, ": server returned invalid JSON"));
		}
		auto root = doc->GetRoot();
		auto token_response = rest_api_objects::OAuthTokenResponse::FromJSON(root);

		// Validate token_type is bearer
		if (!absl::EqualsIgnoreCase(token_response.token_type, "bearer")) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("token_type return value '", token_response.token_type,
			                        "' is not supported, only supports 'bearer' currently."));
		}

		return token_response;
	} else if (response->status >= HTTPStatusCode::BadRequest_400 &&
	           response->status < HTTPStatusCode::InternalServerError_500) {
		// Client error: Try to parse OAuth2 error response (RFC 6749 Section 5.2)
		JSONParseError parse_error;
		auto doc = JSONDocument::TryParse(response->body.c_str(), response->body.size(), parse_error);
		if (doc) {
			auto root = doc->GetRoot();
			try {
				auto oauth_error = rest_api_objects::OAuthError::FromJSON(root);
				const auto &description = oauth_error.error_description;
				const auto &error_uri = oauth_error.error_uri;
				THROW_SQL_ERROR(
				    ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				    ERR_MSG("OAuth2 token request failed (", magic_enum::enum_name(response->status),
				            "): ", oauth_error._error, description ? " - " : "",
				            description ? std::string_view {*description} : std::string_view {}, error_uri ? " (see " : "",
				            error_uri ? std::string_view {*error_uri} : std::string_view {}, error_uri ? ")" : ""));
			} catch (const irs::SqlException &ex) {
				// Not a valid OAuth error response, fall through to generic error
				if (ex.Error().errcode != ERRCODE_PROTOCOL_VIOLATION) {
					throw;
				}
			}
		}
		// Generic client error
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
		                ERR_MSG("Could not get token from ", uri, ": HTTP ", magic_enum::enum_name(response->status),
		                        " - ", response->body));
	} else {
		// Server error or other status
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
		                ERR_MSG("Could not get token from ", uri, ": HTTP ", magic_enum::enum_name(response->status),
		                        " - ", response->reason));
	}
}

} // namespace

std::unique_ptr<OAuth2Authorization> OAuth2Authorization::FromAttachOptions(AttachedDatabase &db, ClientContext &context,
                                                                       IcebergAttachOptions &input) {
	irs::containers::NodeHashMap<std::string, Value> remaining_options;
	case_insensitive_map_t<Value> create_secret_options;
	std::string secret;
	std::string default_region;

	static const irs::containers::NodeHashSet<std::string> recognized_create_secret_options {
	    "oauth2_scope", "oauth2_server_uri", "oauth2_grant_type",      "token",
	    "client_id",    "client_secret",     "access_delegation_mode", "extra_http_headers"};

	for (auto &entry : input.options) {
		auto lower_name = absl::AsciiStrToLower(entry.first);
		if (lower_name == "secret") {
			secret = entry.second.ToString();
		} else if (lower_name == "default_region") {
			default_region = entry.second.ToString();
		} else if (recognized_create_secret_options.count(lower_name)) {
			create_secret_options.emplace(std::move(entry));
		} else {
			remaining_options.emplace(std::move(entry));
		}
	}

	std::unique_ptr<SecretEntry> iceberg_secret;
	std::unique_ptr<BaseSecret> new_secret;

	if (create_secret_options.empty()) {
		//! Look up an ICEBERG secret
		iceberg_secret = IcebergCatalog::GetIcebergSecret(context, secret);
		if (!iceberg_secret) {
			if (!secret.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
				                ERR_MSG("No ICEBERG secret by the name of '", secret, "' could be found"));
			} else {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("AUTHORIZATION_TYPE is 'oauth2', yet no 'secret' was provided, and no "
				                        "client_id+client_secret were provided. Please provide one of the listed options "
				                        "or change the 'authorization_type'."));
			}
		}
		auto &kv_iceberg_secret = dynamic_cast<const KeyValueSecret &>(*iceberg_secret->secret);
		auto uri_from_secret = kv_iceberg_secret.TryGetValue("uri");
		auto legacy_endpoint_from_secret = kv_iceberg_secret.TryGetValue("endpoint");
		if (!uri_from_secret.IsNull() && !legacy_endpoint_from_secret.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("ICEBERG secret '", iceberg_secret->secret->GetName().GetIdentifierName(),
			                        "' contains both 'uri' and deprecated 'endpoint'; use only 'uri'"));
		}
		if (input.catalog_uri.empty()) {
			if (uri_from_secret.IsNull() && legacy_endpoint_from_secret.IsNull()) {
				THROW_SQL_ERROR(
				    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				    ERR_MSG("No 'uri' was given to attach, and no 'uri' could be retrieved from the ICEBERG secret!"));
			}
			if (!legacy_endpoint_from_secret.IsNull()) {
				context.WarnUser("The ICEBERG secret option 'endpoint' is deprecated; use 'uri' instead");
				uri_from_secret = legacy_endpoint_from_secret;
			}
			DUCKDB_LOG(context, IcebergLogType, "'uri' is inferred from the ICEBERG secret '%s'",
			           iceberg_secret->secret->GetName().GetIdentifierName());
			input.catalog_uri = uri_from_secret.ToString();
		}
		if (absl::EqualsIgnoreCase(iceberg_secret->secret->GetProvider().GetIdentifierName(), "google")) {
			auto google_result = GoogleAuthorization::FromSecret(db, context, kv_iceberg_secret);
			input.options = std::move(remaining_options);
			return google_result;
		}
	} else {
		if (!secret.empty()) {
			std::set<std::string> option_names;
			for (auto &entry : create_secret_options) {
				option_names.insert(entry.first);
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Both 'secret' and the following oauth2 option(s) were given: ",
			                        absl::StrJoin(option_names, ", "), ". These are mutually exclusive"));
		}

		CreateSecretInput create_secret_input;
		if (!input.catalog_uri.empty()) {
			create_secret_options["uri"] = input.catalog_uri;
		}
		create_secret_input.options = std::move(create_secret_options);
		new_secret = OAuth2Authorization::CreateCatalogSecretFunction(context, create_secret_input);
	}

	const auto &kv_secret = dynamic_cast<const KeyValueSecret &>(new_secret ? *new_secret : *iceberg_secret->secret);
	const auto server_uri = kv_secret.TryGetValue("oauth2_server_uri");
	const auto scope = kv_secret.TryGetValue("oauth2_scope");
	auto result = std::make_unique<OAuth2Authorization>(db, ExtractOAuth2CredentialsFromSecret(kv_secret),
	                                             server_uri.IsNull() ? "" : server_uri.ToString(),
	                                             scope.IsNull() ? "" : scope.ToString(), default_region);
	const auto token = kv_secret.TryGetValue("token");
	if (token.IsNull()) {
		throw HTTPException(absl::StrCat("Failed to retrieve OAuth2 token from ", result->uri));
	}
	{
		absl::MutexLock lock(result->token_mutex);
		result->token = token.ToString();

		const auto expires_in = kv_secret.TryGetValue("expires_in");
		if (!expires_in.IsNull() && expires_in.type().id() == LogicalTypeId::INTEGER &&
		    (new_secret || expires_in.GetValue<int32_t>() > 0)) {
			// Preserve the refresh credentials extracted above.
			result->UpdateTokenState(result->token, expires_in.GetValue<int32_t>(), "");
		}
	}

	IcebergAuthorization::ParseExtraHttpHeaders(kv_secret.TryGetValue("extra_http_headers"),
	                                            result->extra_http_headers);

	input.options = std::move(remaining_options);
	return result;
}

std::unique_ptr<BaseSecret> OAuth2Authorization::CreateCatalogSecretFunction(ClientContext &context,
                                                                        CreateSecretInput &input) {
	// apply any overridden settings
	std::vector<std::string> prefix_paths;
	auto result = std::make_unique<KeyValueSecret>(prefix_paths, "iceberg", "config", input.name);
	result->redact_keys = {"token", "client_id", "client_secret", "refresh_token"};

	auto &accepted_parameters = IcebergSecretOptions();
	bool uri_option_set = false;
	bool legacy_endpoint_option_set = false;
	for (const auto &named_param : input.options) {
		uri_option_set |= absl::EqualsIgnoreCase(named_param.first, "uri");
		legacy_endpoint_option_set |= absl::EqualsIgnoreCase(named_param.first, "endpoint");
	}
	if (uri_option_set && legacy_endpoint_option_set) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Both 'uri' and deprecated 'endpoint' were provided for an ICEBERG secret; use only 'uri'"));
	}
	if (legacy_endpoint_option_set) {
		context.WarnUser("The ICEBERG secret option 'endpoint' is deprecated; use 'uri' instead");
	}

	for (const auto &named_param : input.options) {
		auto &param_name = named_param.first;
		auto it = accepted_parameters.find(param_name);
		if (it != accepted_parameters.end()) {
			auto normalized_param_name = absl::EqualsIgnoreCase(param_name, "endpoint") ? "uri" : param_name;
			// Special handling for extra_http_headers (MAP type)
			if (absl::EqualsIgnoreCase(param_name, "extra_http_headers")) {
				// Store the MAP value directly, will be parsed later when creating authorization
				result->secret_map[Identifier(normalized_param_name)] = named_param.second;
			} else if (absl::EqualsIgnoreCase(param_name, "expires_in")) {
				// Store expires_in as INTEGER (not string)
				result->secret_map[Identifier(normalized_param_name)] = named_param.second;
			} else {
				auto value = named_param.second.ToString();
				if (normalized_param_name == "uri") {
					StringUtil::RTrim(value, "/");
				}
				result->secret_map[Identifier(normalized_param_name)] = std::move(value);
			}
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Unknown named parameter passed to CreateIRCSecretFunction: ", param_name));
		}
	}

	//! ---- Token ----
	auto token_it = result->secret_map.find("token");
	if (token_it != result->secret_map.end()) {
		return std::move(result);
	}

	//! ---- OAuth2 Server URI (with deprecated catalog-relative fallback) ----
	std::string server_uri;
	auto oauth2_server_uri_it = result->secret_map.find("oauth2_server_uri");
	auto catalog_uri_it = result->secret_map.find("uri");
	if (oauth2_server_uri_it != result->secret_map.end()) {
		server_uri = oauth2_server_uri_it->second.ToString();
	} else if (catalog_uri_it != result->secret_map.end()) {
		DUCKDB_LOG(
		    context, IcebergLogType,
		    "'oauth2_server_uri' is not set, defaulting to deprecated '{uri}/v1/oauth/tokens' oauth2_server_uri");
		server_uri = absl::StrCat(catalog_uri_it->second.ToString(), "/v1/oauth/tokens");
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("AUTHORIZATION_TYPE is 'oauth2', yet no 'oauth2_server_uri' was provided, and no 'uri' "
		                        "was provided to fall back on. Please provide one or change the "
		                        "'authorization_type'."));
	}

	//! ---- Client ID + Client Secret ----
	case_insensitive_set_t required_parameters {"client_id", "client_secret"};
	for (auto &param : required_parameters) {
		if (!result->secret_map.count(Identifier(param))) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Missing required parameter '", param, "' for authorization_type 'oauth2'"));
		}
	}

	//! ---- Grant Type and Token Acquisition ----
	// Determine which grant type to use for initial token acquisition
	std::string scope_to_use;

	// Check if refresh_token was provided
	auto refresh_token_it = result->secret_map.find("refresh_token");
	if (refresh_token_it != result->secret_map.end()) {
		// User provided a refresh_token - use refresh_token grant
		// Don't send scope in refresh_token grant (use original token scopes)
		// Per RFC 6749 Section 6, scope is optional and if omitted, is treated as equal to original scope
		auto scope_it = result->secret_map.find("oauth2_scope");
		scope_to_use = (scope_it != result->secret_map.end()) ? scope_it->second.ToString() : "";
	} else {
		// No refresh_token - use client_credentials grant
		auto grant_type_it = result->secret_map.find("oauth2_grant_type");
		if (grant_type_it != result->secret_map.end()) {
			auto grant_type_to_use = grant_type_it->second.ToString();
			if (!absl::EqualsIgnoreCase(grant_type_to_use, "client_credentials")) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("Unsupported option ('", grant_type_to_use,
				                        "') for 'oauth2_grant_type', only supports 'client_credentials' currently"));
			}
		}
		// Default scope for client_credentials grant
		if (!result->secret_map.count("oauth2_scope")) {
			result->secret_map["oauth2_scope"] = "PRINCIPAL_ROLE:ALL";
		}
		scope_to_use = result->secret_map["oauth2_scope"].ToString();
	}

	// Make a request to the oauth2 server uri to get the (bearer) token
	// Store the full response to capture expires_in and refresh_token
	auto credentials = ExtractOAuth2CredentialsFromSecret(*result);
	auto token_response = FetchOAuth2TokenResponse(context, *credentials, server_uri, scope_to_use);

	result->secret_map["token"] = token_response.access_token;

	// Store refresh_token if present (RFC 6749 Section 6)
	if (token_response.refresh_token && !token_response.refresh_token->empty()) {
		result->secret_map["refresh_token"] = *token_response.refresh_token;
	}

	// Store expires_in if present
	if (token_response.expires_in) {
		result->secret_map["expires_in"] = Value::INTEGER(*token_response.expires_in);
	}

	// Store the credentials for later refresh (already in secret_map)
	// We keep client_id, client_secret, oauth2_server_uri, oauth2_scope for refresh

	return std::move(result);
}

std::unique_ptr<HTTPResponse> OAuth2Authorization::Request(RequestType request_type, ClientContext &context,
                                                      const IRCEndpointBuilder &endpoint_builder, HTTPHeaders &headers,
                                                      const std::string &data) {
	// --- Step 1: Proactive refresh under lock, then copy token ---
	// Serialized refresh: at most one thread refreshes at a time.
	// Refresh I/O under lock is acceptable (rare, bounded by token lifetime).
	// Threads that queue behind the mutex will re-check expiry, see the
	// fresh token, and skip refresh.
	std::string bearer_token;
	{
		absl::MutexLock lock(token_mutex);
		if (IsTokenExpiredUnlocked(context) && CanRefreshUnlocked()) {
			RefreshAccessTokenUnlocked(context);
		}
		bearer_token = token;
	}
	// Lock released -- catalog HTTP request runs concurrently with other threads.

	// --- Step 2: Build headers and make the catalog request ---
	for (auto &entry : extra_http_headers) {
		headers.Insert(entry.first, entry.second);
	}
	if (!bearer_token.empty()) {
		headers["Authorization"] = absl::StrCat("Bearer ", bearer_token);
	}

	auto response = APIUtils::Request(request_type, context, endpoint_builder, headers, data);

	// --- Step 3: Reactive 401 refresh (exactly once) ---
	// If the server rejected our token (e.g., revoked before expiry, clock skew,
	// audience change), refresh once and retry. Guard against infinite loops.
	if (response->status == HTTPStatusCode::Unauthorized_401) {
		bool should_retry = false;
		{
			absl::MutexLock lock(token_mutex);
			if (CanRefreshUnlocked()) {
				RefreshAccessTokenUnlocked(context);
				bearer_token = token;
				should_retry = true;
			}
		}
		// Lock released before retry -- avoid serializing catalog requests
		if (should_retry) {
			headers["Authorization"] = absl::StrCat("Bearer ", bearer_token);
			response = APIUtils::Request(request_type, context, endpoint_builder, headers, data);
		}
	}

	return response;
}

void OAuth2Authorization::SetCatalogSecretParameters(CreateSecretFunction &function) {
	auto &options = IcebergSecretOptions();
	for (auto &option : options) {
		function.named_parameters[Identifier(option.first)] = option.second;
	}
}

void OAuth2Authorization::UpdateTokenState(const std::string &new_token, int32_t expires_in_seconds,
                                           const std::string &new_refresh_token) {
	token = new_token;

	// Only update refresh_token if a new one is provided (RFC 6749 Section 6)
	// "The authorization server MAY issue a new refresh token, in which case
	// the client MUST discard the old refresh token and replace it with the new one."
	// If no new refresh_token is provided, keep the existing one.
	//
	// NOTE: Rotation is in-memory only. The original secret in SecretManager is NOT updated.
	// After DETACH + re-ATTACH, the rotated refresh_token is lost and the client falls back
	// to client_credentials if available. This is a known limitation.
	if (!new_refresh_token.empty()) {
		D_ASSERT(credentials);
		credentials = std::make_unique<RefreshTokenCredentials>(GetClientCredentials(*credentials), new_refresh_token);
	}

	// Determine which expires_in to use
	int32_t effective_expires_in = expires_in_seconds;
	if (expires_in_seconds <= 0) {
		// Server omitted expires_in: reuse previous value if available, else use conservative default
		if (last_expires_in > 0) {
			effective_expires_in = last_expires_in;
		} else {
			// No previous expiry known: apply conservative default (1 hour)
			effective_expires_in = 3600;
		}
	} else {
		// Store the new expires_in for future reuse
		last_expires_in = expires_in_seconds;
	}

	if (effective_expires_in > 0) {
		// Calculate expiry time with safety buffer (clamped to avoid negative durations)
		auto now = std::chrono::system_clock::now();
		auto buffer_seconds =
		    std::min(30, effective_expires_in / 2); // Use 30s or half the lifetime, whichever is smaller
		auto expiry_duration = std::chrono::seconds(effective_expires_in - buffer_seconds);
		auto expiry_time = now + expiry_duration;
		token_expires_at = std::chrono::duration_cast<std::chrono::seconds>(expiry_time.time_since_epoch()).count();
	} else {
		// No expiry information available at all (shouldn't happen with the logic above)
		token_expires_at = 0;
	}
}

bool OAuth2Authorization::IsTokenExpiredUnlocked(ClientContext &context) const {
	// Test hook to force token expiry (for test infrastructure)
	Value force_expiry_val;
	if (context.TryGetCurrentSetting("iceberg_test_force_token_expiry", force_expiry_val)) {
		if (!force_expiry_val.IsNull() && force_expiry_val.type().id() == LogicalTypeId::BOOLEAN &&
		    force_expiry_val.GetValue<bool>()) {
			return true;
		}
	}

	// Check normal expiry
	if (token_expires_at == 0) {
		// No expiry set = token never expires (static token or no expires_in in response)
		return false;
	}

	auto now = std::chrono::system_clock::now();
	auto now_seconds = std::chrono::duration_cast<std::chrono::seconds>(now.time_since_epoch()).count();
	return now_seconds >= token_expires_at;
}

bool OAuth2Authorization::CanRefreshUnlocked() const {
	// Token-only configurations have no credentials with which to acquire a new token.
	return credentials && !uri.empty();
}

void OAuth2Authorization::RefreshAccessTokenUnlocked(ClientContext &context) {
	if (!CanRefreshUnlocked()) {
		throw HTTPException("Cannot refresh access token: no refresh_token and no client credentials available");
	}

	rest_api_objects::OAuthTokenResponse token_response;
	if (credentials->grant_type == OAuth2GrantType::REFRESH_TOKEN) {
		try {
			token_response = FetchOAuth2TokenResponse(context, *credentials, uri, scope);
		} catch (std::exception &) {
			// A failed refresh-token grant can fall back to client credentials.
			const auto &client = GetClientCredentials(*credentials);
			credentials = std::make_unique<ClientCredentials>(client.client_id, client.client_secret);
			token_response = FetchOAuth2TokenResponse(context, *credentials, uri, scope);
		}
	} else {
		token_response = FetchOAuth2TokenResponse(context, *credentials, uri, scope);
	}

	// Update our token state with the new token (UpdateTokenState assumes lock is held)
	UpdateTokenState(token_response.access_token, token_response.expires_in.value_or(0),
	                 token_response.refresh_token.value_or(""));
}

} // namespace duckdb
