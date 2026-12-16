#include "iresearch/httpfs/s3/s3_auth.hpp"

#include "iresearch/httpfs/s3/aws_credential_chain.hpp"
#include "iresearch/httpfs/s3/s3_url.hpp"

#include "iresearch/common/crypto/md5.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/blob.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <cstdlib>

namespace duckdb {

S3SSECustomerKey::S3SSECustomerKey(std::string key_p, std::string key_md5_p)
    : key(std::move(key_p)), key_md5(std::move(key_md5_p)) {
}

S3SSECustomerKey S3SSECustomerKey::Create(const std::string &key) {
	std::string decoded_key;
	try {
		decoded_key = Blob::FromBase64(key);
	} catch (const irs::SqlException &e) {
		if (e.Error().errcode != ERRCODE_INVALID_PARAMETER_VALUE) {
			throw;
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("SSE_C_KEY must be a valid base64-encoded 256-bit key"));
	}
	if (decoded_key.size() != 32 || Blob::ToBase64(decoded_key) != key) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("SSE_C_KEY must be a valid base64-encoded 256-bit key"));
	}

	MD5Context md5_context;
	md5_context.Add(decoded_key);
	data_t md5_hash[MD5Context::MD5_HASH_LENGTH_BINARY];
	md5_context.Finish(md5_hash);
	string_t md5_blob(const_char_ptr_cast(md5_hash), MD5Context::MD5_HASH_LENGTH_BINARY);
	return S3SSECustomerKey(key, Blob::ToBase64(md5_blob));
}

bool S3SSECustomerKey::operator==(const S3SSECustomerKey &other) const {
	return key == other.key && key_md5 == other.key_md5;
}

void AWSEnvironmentCredentialsProvider::SetExtensionOptionValue(const Identifier &key, const char *env_var_name) {
	const auto env_value = std::getenv(env_var_name);
	if (env_value) {
		if (absl::EqualsIgnoreCase(env_value, "false")) {
			this->config.SetOption(key, Value(false));
		} else if (absl::EqualsIgnoreCase(env_value, "true")) {
			this->config.SetOption(key, Value(true));
		} else {
			this->config.SetOption(key, Value(env_value));
		}
	}
}

void AWSEnvironmentCredentialsProvider::SetAll() {
	this->SetExtensionOptionValue("s3_region", DEFAULT_REGION_ENV_VAR);
	this->SetExtensionOptionValue("s3_region", REGION_ENV_VAR);
	this->SetExtensionOptionValue("s3_endpoint", SDB_ENDPOINT_ENV_VAR);
	this->SetExtensionOptionValue("s3_use_ssl", SDB_USE_SSL_ENV_VAR);
	this->SetExtensionOptionValue("s3_url_style", SDB_URL_STYLE_ENV_VAR);
	this->SetExtensionOptionValue("s3_kms_key_id", SDB_KMS_KEY_ID_ENV_VAR);
	this->SetExtensionOptionValue("s3_requester_pays", SDB_REQUESTER_PAYS_ENV_VAR);
}

S3AuthParams::S3AuthParams() = default;

bool S3AuthCredentials::operator==(const S3AuthCredentials &other) const {
	return region == other.region && access_key_id == other.access_key_id &&
	       secret_access_key == other.secret_access_key && session_token == other.session_token &&
	       oauth2_bearer_token == other.oauth2_bearer_token && from_chain == other.from_chain;
}

bool S3AuthURLParams::operator==(const S3AuthURLParams &other) const {
	return endpoint == other.endpoint && endpoint_mode == other.endpoint_mode && style == other.style &&
	       compatibility_mode == other.compatibility_mode;
}

bool S3AuthRequestOptions::operator==(const S3AuthRequestOptions &other) const {
	return kms_key_id == other.kms_key_id && sse_customer_key == other.sse_customer_key &&
	       requester_pays == other.requester_pays && user_project == other.user_project;
}

S3AuthParams S3AuthResolver::Resolve(optional_ptr<FileOpener> opener, FileOpenerInfo &info) {
	// Without a FileOpener we cannot access settings or secrets.
	if (!opener) {
		S3AuthConfig config;
		config.route = S3UrlScheme::MatchRoutedUrl(info.file_path);
		return Resolve(std::move(config), info.file_path);
	}

	auto secret_types = S3SecretConfig::SecretTypes();
	S3KeyValueReader secret_reader(*opener, info, secret_types.data(), secret_types.size());
	return Resolve(secret_reader, info.file_path);
}

S3AuthParams S3AuthResolver::Resolve(S3KeyValueReader &secret_reader, const std::string &file_path) {
	return Resolve(ReadConfig(secret_reader, file_path), file_path);
}

static void SetEndpoint(S3AuthConfig &config, std::string endpoint) {
	config.endpoint = std::move(endpoint);
	auto trimmed_endpoint = config.endpoint;
	absl::StripAsciiWhitespace(&trimmed_endpoint);
	config.endpoint_mode = trimmed_endpoint.empty() ? S3EndpointMode::AUTOMATIC : S3EndpointMode::EXPLICIT;
}

S3AuthConfig S3AuthResolver::ReadConfig(S3KeyValueReader &secret_reader, const std::string &file_path) {
	S3AuthConfig config;
	config.route = S3UrlScheme::MatchRoutedUrl(file_path);
	auto &credentials = config.credentials;
	auto &request_options = config.request_options;
	secret_reader.TryGetSecretKeyOrSetting("region", "s3_region", credentials.region);
	const bool key_configured = static_cast<bool>(
	    secret_reader.TryGetSecretKeyOrSetting("key_id", "s3_access_key_id", credentials.access_key_id));
	const bool secret_configured = static_cast<bool>(
	    secret_reader.TryGetSecretKeyOrSetting("secret", "s3_secret_access_key", credentials.secret_access_key));
	config.use_credential_chain = !key_configured && !secret_configured && secret_reader.UsesEnvironment();
	secret_reader.TryGetSecretKeyOrSetting("session_token", "s3_session_token", credentials.session_token);
	if (config.use_credential_chain && config.route.type != S3ProviderType::S3) {
		config.use_credential_chain = false;
		if (auto environment = AWSCredentialChain::Environment()) {
			credentials.access_key_id = std::move(environment->access_key_id);
			credentials.secret_access_key = std::move(environment->secret_access_key);
			credentials.session_token = std::move(environment->session_token);
		}
	}
	secret_reader.TryGetSecretKeyOrSetting("use_ssl", "s3_use_ssl", config.use_ssl);
	secret_reader.TryGetSecretKeyOrSetting("kms_key_id", "s3_kms_key_id", request_options.kms_key_id);
	std::string sse_c_key;
	if (secret_reader.TryGetSecretKey("sse_c_key", sse_c_key)) {
		request_options.sse_customer_key = S3SSECustomerKey::Create(sse_c_key);
	}
	secret_reader.TryGetSecretKeysOrSetting("url_compatibility_mode", "s3_url_compatibility_mode",
	                                        "s3_url_compatibility_mode", config.compatibility_mode);
	secret_reader.TryGetSecretKeyOrSetting("requester_pays", "s3_requester_pays", request_options.requester_pays);

	std::string endpoint;
	auto endpoint_result = secret_reader.TryGetSecretKeyOrSetting("endpoint", "s3_endpoint", endpoint);
	auto url_style_result = secret_reader.TryGetSecretKeyOrSetting("url_style", "s3_url_style", config.url_style);
	if (config.route.type == S3ProviderType::GCS) {
		if (endpoint_result && endpoint_result.GetScope() == SettingScope::SECRET) {
			SetEndpoint(config, std::move(endpoint));
		}
		if (config.url_style.empty() || !url_style_result || url_style_result.GetScope() != SettingScope::SECRET) {
			config.url_style = "path";
		}
		secret_reader.TryGetSecretKeyOrSetting("user_project", "gcs_user_project", request_options.user_project);
		secret_reader.TryGetSecretKey("bearer_token", credentials.oauth2_bearer_token);
	} else {
		SetEndpoint(config, std::move(endpoint));
	}
	return config;
}

static bool EndpointIsAWS(const NormalizedS3Endpoint &endpoint) {
	if (endpoint.IsEmpty()) {
		return true;
	}
	return absl::StartsWith(endpoint.GetHost(), "s3.") &&
	       absl::EndsWith(endpoint.GetHost(), ".amazonaws.com");
}

static bool EndpointIsUnresolved(const std::string &endpoint) {
	auto trimmed_endpoint = endpoint;
	absl::StripAsciiWhitespace(&trimmed_endpoint);
	return trimmed_endpoint.empty();
}

S3URLStyle S3AuthURLParams::ParseStyle(const std::string &url_style) {
	if (url_style.empty() || url_style == "vhost" || url_style == "virtual") {
		return S3URLStyle::VIRTUAL_HOSTED;
	}
	if (url_style == "path") {
		return S3URLStyle::PATH;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
	                ERR_MSG("Invalid S3 URL style '", url_style,
	                        "': expected 'vhost', 'virtual', 'path', or an empty string"));
}

S3AuthParams S3AuthResolver::Resolve(S3AuthConfig config, const std::string &file_path) {
	S3Url::ApplyAuthQueryParameters(file_path, config);
	auto &credentials = config.credentials;
	auto &request_options = config.request_options;

	if (config.route.type == S3ProviderType::GCS) {
		if (EndpointIsUnresolved(config.endpoint)) {
			config.endpoint = "storage.googleapis.com";
			config.endpoint_mode = S3EndpointMode::AUTOMATIC;
		}
		if (config.url_style.empty()) {
			config.url_style = "path";
		}
		if (credentials.region.empty() && credentials.oauth2_bearer_token.empty() &&
		    (!credentials.secret_access_key.empty() || !credentials.access_key_id.empty())) {
			credentials.region = "auto";
		}
	}

	if (config.route.type == S3ProviderType::S3 && config.use_credential_chain && credentials.access_key_id.empty() &&
	    credentials.secret_access_key.empty() && credentials.oauth2_bearer_token.empty()) {
		if (auto chain = AWSCredentialChain::Get().Current()) {
			credentials.access_key_id = chain->access_key_id;
			credentials.secret_access_key = chain->secret_access_key;
			credentials.session_token = chain->session_token;
			credentials.from_chain = true;
		}
	}

	auto style = S3AuthURLParams::ParseStyle(config.url_style);
	if (config.route.type == S3ProviderType::GCS && request_options.requester_pays &&
	    request_options.user_project.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("GCS Requester Pays requires a billing project; set USER_PROJECT in the GCS secret, "
		                        "set gcs_user_project, or pass gcs_user_project in the URL."));
	}
	if ((config.route.IsAlias() || config.route.type == S3ProviderType::R2) && EndpointIsUnresolved(config.endpoint)) {
		if (config.route.type == S3ProviderType::R2) {
			throw IOException("R2 requires an endpoint; provide account_id in the secret or s3_endpoint in the URL");
		}
		throw IOException("An aliased URL scheme requires an endpoint; provide ENDPOINT in the secret, set "
		                  "s3_endpoint, or pass s3_endpoint in the URL");
	}

	auto endpoint = NormalizedS3Endpoint::Parse(config.endpoint, config.use_ssl);
	if (config.route.type == S3ProviderType::S3 && !config.route.IsAlias() &&
	    endpoint.GetHost() == "s3.amazonaws.com" && endpoint.GetBasePath().empty() && endpoint.IsDefaultPort()) {
		config.endpoint_mode = S3EndpointMode::AUTOMATIC;
	}
	if (config.route.type == S3ProviderType::S3 &&
	    (config.endpoint_mode == S3EndpointMode::AUTOMATIC || EndpointIsAWS(endpoint))) {
		if (credentials.region.empty()) {
			if (credentials.access_key_id.empty()) {
				if (config.endpoint_mode == S3EndpointMode::AUTOMATIC) {
					endpoint.SetHost("s3.amazonaws.com");
				}
			} else {
				credentials.region = "us-east-1";
			}
		}
		if (config.endpoint_mode == S3EndpointMode::AUTOMATIC && !credentials.region.empty()) {
			endpoint.SetHost(absl::StrCat("s3.", credentials.region, ".amazonaws.com"));
		}
	}

	S3AuthParams result;
	result.provider = S3Provider::Resolve(std::move(config.route), endpoint);
	result.credentials = std::move(credentials);
	result.url = {std::move(endpoint), config.endpoint_mode, style, config.compatibility_mode};
	result.request_options = std::move(request_options);
	result.refresh_identity = {config.use_ssl};
	if (result.request_options.sse_customer_key) {
		if (!result.request_options.kms_key_id.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("SSE_C_KEY and KMS_KEY_ID cannot be configured together"));
		}
		if (!result.provider.SupportsSSECustomerKey()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("SSE_C_KEY is only supported for S3-compatible endpoints"));
		}
		if (!result.url.endpoint.UsesSSL()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("SSE_C_KEY requires an HTTPS endpoint"));
		}
		if (result.credentials.access_key_id.empty() || result.credentials.secret_access_key.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("SSE_C_KEY requires both KEY_ID and SECRET for signed S3 requests"));
		}
	}
	return result;
}

S3AuthParams S3AuthParams::WithCurrentCredentials() const {
	auto result = *this;
	if (!credentials.from_chain) {
		return result;
	}
	auto chain = AWSCredentialChain::Get().Current();
	if (!chain) {
		throw IOException("The AWS credentials of this process are gone");
	}
	result.credentials.access_key_id = chain->access_key_id;
	result.credentials.secret_access_key = chain->secret_access_key;
	result.credentials.session_token = chain->session_token;
	return result;
}

S3AuthParams S3AuthParams::WithRegion(std::string region) const {
	auto result = *this;
	result.credentials.region = std::move(region);
	if (result.provider.GetType() == S3ProviderType::S3 && result.url.endpoint_mode == S3EndpointMode::AUTOMATIC) {
		result.url.endpoint.SetHost(absl::StrCat("s3.", result.credentials.region, ".amazonaws.com"));
	}
	result.provider = S3Provider::Resolve(result.provider.GetRoute(), result.url.endpoint);
	return result;
}

bool S3AuthParams::operator==(const S3AuthParams &other) const {
	return provider == other.provider && credentials == other.credentials && url == other.url &&
	       request_options == other.request_options;
}

S3KeyValueReader::S3KeyValueReader(FileOpener &opener_p, optional_ptr<FileOpenerInfo> info, const char **secret_types,
                                   const idx_t secret_types_len)
    : S3KeyValueReader(KeyValueSecretReader {opener_p, info, secret_types, secret_types_len}) {
}

S3KeyValueReader::S3KeyValueReader(const KeyValueSecretReader &_reader) : reader(_reader) {
	Value use_env_vars_for_secret_info_setting;
	reader.TryGetSecretKeyOrSetting("enable_global_s3_configuration", "enable_global_s3_configuration",
	                                use_env_vars_for_secret_info_setting);
	use_env_variables_for_secret_settings = use_env_vars_for_secret_info_setting.GetValue<bool>();
}

} // namespace duckdb
