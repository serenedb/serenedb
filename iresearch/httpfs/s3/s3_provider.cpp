#include "iresearch/httpfs/s3/s3_provider.hpp"

#include "iresearch/httpfs/s3/s3_auth.hpp"
#include "iresearch/httpfs/http/httpfs.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/common/http_util.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/secret/secret.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>
#include <string_view>

namespace duckdb {

namespace {

constexpr std::string_view GCS_GENERATION_TAG = "gcs-generation:";

} // namespace

const char *S3Provider::GetVersionParameterName(HTTPObjectVersionType type) {
	switch (type) {
	case HTTPObjectVersionType::S3_VERSION_ID:
		return "s3_version_id";
	case HTTPObjectVersionType::GCS_GENERATION:
		return "gcs_generation";
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Object version is not set"));
	}
}

HTTPObjectVersion S3Provider::ParseVersionValue(HTTPObjectVersionType type, std::string_view value) {
	if (type == HTTPObjectVersionType::S3_VERSION_ID) {
		if (value.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG(GetVersionParameterName(type), " cannot be empty"));
		}
		return HTTPObjectVersion(type, std::string{value});
	}
	D_ASSERT(type == HTTPObjectVersionType::GCS_GENERATION);
	uint64_t generation = 0;
	const auto end = value.data() + value.size();
	const auto [parsed_end, error] = fast_float::from_chars(value.data(), end, generation);
	if (error != std::errc {} || parsed_end != end || generation == 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG(GetVersionParameterName(type), " must be a positive uint64 decimal"));
	}
	return HTTPObjectVersion(type, absl::StrCat(generation));
}

HTTPObjectVersion S3Provider::ParseObjectVersion(S3ProviderType provider, irs::containers::NodeHashMap<std::string, std::string> &query_params) {
	HTTPObjectVersion result;
	for (const auto type : {HTTPObjectVersionType::S3_VERSION_ID, HTTPObjectVersionType::GCS_GENERATION}) {
		const auto name = GetVersionParameterName(type);
		auto entry = query_params.find(name);
		if (entry == query_params.end()) {
			continue;
		}
		if (type == HTTPObjectVersionType::GCS_GENERATION && provider != S3ProviderType::GCS) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG(name, " is only supported for GCS URLs"));
		}
		if (result.IsSet()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG(name, " and ", GetVersionParameterName(result.GetType()), " cannot be combined"));
		}
		result = ParseVersionValue(type, entry->second);
		query_params.erase(entry);
	}
	return result;
}

HTTPObjectVersion S3Provider::ReadObjectVersion(const HTTPHeaders &headers) const {
	if (GetType() == S3ProviderType::GCS && headers.HasHeader("x-goog-generation")) {
		HTTPObjectVersion result;
		for (const auto &value : headers.GetHeaderValues("x-goog-generation")) {
			auto version = ParseVersionValue(HTTPObjectVersionType::GCS_GENERATION, value);
			if (result.IsSet() && result.GetValue() != version.GetValue()) {
				throw IOException("Conflicting x-goog-generation response headers");
			}
			result = std::move(version);
		}
		return result;
	}
	if (!headers.HasHeader("x-amz-version-id")) {
		return {};
	}
	const auto &value = headers.GetHeaderValue("x-amz-version-id");
	return value.empty() ? HTTPObjectVersion() : ParseVersionValue(HTTPObjectVersionType::S3_VERSION_ID, value);
}

const char *S3Provider::GetVersionQueryParameter(const HTTPObjectVersion &version) const {
	switch (version.GetType()) {
	case HTTPObjectVersionType::S3_VERSION_ID:
		return "versionId";
	case HTTPObjectVersionType::GCS_GENERATION:
		if (GetType() != S3ProviderType::GCS) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("GCS generation selection requires a GCS provider"));
		}
		return "generation";
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Object version is not set"));
	}
}

HTTPObjectVersion S3Provider::ReadObjectVersion(const ExtendedOpenFileInfo &info) const {
	irs::containers::NodeHashMap<std::string, std::string> versions;
	for (auto type : {HTTPObjectVersionType::S3_VERSION_ID, HTTPObjectVersionType::GCS_GENERATION}) {
		auto name = GetVersionParameterName(type);
		auto entry = info.options.find(name);
		if (entry != info.options.end()) {
			versions.emplace(name, entry->second.ToString());
		}
	}
	if (versions.empty() && GetType() == S3ProviderType::GCS && info.etag) {
		std::string_view tag = *info.etag;
		if (absl::ConsumePrefix(&tag, GCS_GENERATION_TAG)) {
			return ParseVersionValue(HTTPObjectVersionType::GCS_GENERATION, tag);
		}
	}
	return ParseObjectVersion(GetType(), versions);
}

void S3Provider::ApplyReadCondition(const HTTPReadCondition &condition, HTTPHeaders &headers) const {
	if (condition.type != HTTPReadConditionType::GCS_GENERATION_MATCH) {
		return;
	}
	if (GetType() != S3ProviderType::GCS) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("GCS generation checks require a GCS provider"));
	}
	headers["x-goog-if-generation-match"] = condition.value;
}

std::string S3Provider::GetVersionTag(const HTTPObjectVersion &version, const std::string &etag) const {
	if (version.GetType() == HTTPObjectVersionType::GCS_GENERATION) {
		return absl::StrCat(GCS_GENERATION_TAG, version.GetValue());
	}
	return etag;
}

bool S3MultipartUploadPolicy::operator==(const S3MultipartUploadPolicy &other) const {
	return part_size_strategy == other.part_size_strategy && minimum_part_size == other.minimum_part_size &&
	       maximum_part_size == other.maximum_part_size && maximum_part_count == other.maximum_part_count &&
	       maximum_object_size == other.maximum_object_size;
}

static const std::array<S3ProviderMatch, 6> &ProviderMatches() {
	static const std::array<S3ProviderMatch, 6> provider_matches = {
	    S3ProviderMatch {S3ProviderType::S3, "s3://"},  S3ProviderMatch {S3ProviderType::S3, "s3a://"},
	    S3ProviderMatch {S3ProviderType::S3, "s3n://"}, S3ProviderMatch {S3ProviderType::GCS, "gcs://"},
	    S3ProviderMatch {S3ProviderType::GCS, "gs://"}, S3ProviderMatch {S3ProviderType::R2, "r2://"}};
	return provider_matches;
}

static bool SchemeIsReserved(std::string_view scheme) {
	const auto prefix = absl::StrCat(scheme, "://");
	for (const auto &provider_match : ProviderMatches()) {
		if (prefix == provider_match.prefix) {
			return true;
		}
	}
	if (FileSystem::IsRemoteFile(prefix)) {
		return true;
	}
	// Schemes that list misses: 'file' is the VFS fallback the core registry does not list, and the
	// azure extension serves 'abfs' alongside the 'abfss' the table does list
	return scheme == "file" || scheme == "abfs";
}

static bool SchemeSyntaxIsValid(std::string_view scheme) {
	if (scheme.empty() || !absl::ascii_isalpha(scheme[0])) {
		return false;
	}
	for (idx_t i = 1; i < scheme.size(); i++) {
		if (!absl::ascii_isalnum(scheme[i]) && scheme[i] != '+' && scheme[i] != '-' &&
		    scheme[i] != '.') {
			return false;
		}
	}
	return true;
}

Value S3UrlScheme::NormalizeAliases(const Value &aliases) {
	std::vector<Value> normalized;
	std::vector<std::string> seen;
	if (aliases.IsNull()) {
		return Value::LIST(LogicalType::VARCHAR, std::move(normalized));
	}
	for (auto &element : ListValue::GetChildren(aliases)) {
		if (element.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
			                ERR_MSG("s3_url_scheme_aliases does not accept NULL elements"));
		}
		auto alias = absl::AsciiStrToLower(element.ToString());
		absl::StripAsciiWhitespace(&alias);
		if (!SchemeSyntaxIsValid(alias)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Invalid URL scheme alias '", element.ToString(),
			                        "': provide bare scheme names such as 'oss'"));
		}
		if (SchemeIsReserved(alias)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Scheme '", alias,
			                        "' is already handled by a built-in filesystem and cannot be added to "
			                        "'s3_url_scheme_aliases'"));
		}
		if (absl::c_linear_search(seen, alias)) {
			continue;
		}
		seen.push_back(alias);
		normalized.emplace_back(std::move(alias));
	}
	return Value::LIST(LogicalType::VARCHAR, std::move(normalized));
}

std::vector<std::string> S3UrlScheme::GetAliasPrefixes(const DBConfig &config) {
	Value value;
	if (!config.TryGetCurrentSetting("s3_url_scheme_aliases", value) || value.IsNull() ||
	    value.type().id() != LogicalTypeId::LIST) {
		return {};
	}
	std::vector<std::string> result;
	for (auto &element : ListValue::GetChildren(value)) {
		if (element.IsNull()) {
			continue;
		}
		// Values that were stored without going through the setting callback are filtered here rather
		// than trusted: a reserved scheme would otherwise hijack the filesystem that owns it
		auto alias = absl::AsciiStrToLower(element.ToString());
		if (!SchemeSyntaxIsValid(alias) || SchemeIsReserved(alias)) {
			continue;
		}
		result.push_back(absl::StrCat(alias, "://"));
	}
	return result;
}

const std::array<const char *, 4> &S3SecretConfig::SecretTypes() {
	static constexpr std::array<const char *, 4> SECRET_TYPES = {S3_SECRET_TYPE, R2_SECRET_TYPE, GCS_SECRET_TYPE,
	                                                        AWS_SECRET_TYPE};
	return SECRET_TYPES;
}

const std::array<const char *, 14> &S3SecretConfig::CredentialMaterialKeys() {
	static constexpr std::array<const char *, 14> CREDENTIAL_MATERIAL_KEYS = {
	    "key_id",     "secret",   "session_token",          "region",         "endpoint",     "kms_key_id",
	    "url_style",  "use_ssl",  "url_compatibility_mode", "requester_pays", "bearer_token", "user_project",
	    "account_id", "sse_c_key"};
	return CREDENTIAL_MATERIAL_KEYS;
}

std::optional<S3ProviderMatch> S3UrlScheme::TryMatch(const std::string &url) {
	for (const auto &provider_match : ProviderMatches()) {
		if (absl::StartsWithIgnoreCase(url, provider_match.prefix)) {
			return provider_match;
		}
	}
	return {};
}

std::optional<S3ProviderMatch> S3UrlScheme::TryMatch(const std::string &url, const std::vector<std::string> &scheme_alias_prefixes) {
	auto provider_match = TryMatch(url);
	if (provider_match) {
		return provider_match;
	}
	// Aliased schemes are served by the plain S3 provider
	for (auto &prefix : scheme_alias_prefixes) {
		if (absl::StartsWithIgnoreCase(url, prefix)) {
			return S3ProviderMatch {S3ProviderType::S3, prefix, S3UrlSchemeOrigin::ALIAS};
		}
	}
	return {};
}

S3ProviderMatch S3UrlScheme::Match(const std::string &url) {
	auto provider_match = TryMatch(url);
	if (!provider_match) {
		throw IOException("URL needs to start with %s (or a scheme listed in the 's3_url_scheme_aliases' setting)",
		                  absl::StrJoin(ProviderMatches(), ", ", [](std::string *out, const S3ProviderMatch &entry) {
			                  out->append(entry.prefix);
		                  }));
	}
	return *provider_match;
}

S3ProviderMatch S3UrlScheme::MatchRoutedUrl(const std::string &url) {
	auto provider_match = TryMatch(url);
	if (provider_match) {
		return *provider_match;
	}
	auto scheme_end = url.find("://");
	if (scheme_end == std::string::npos) {
		return Match(url);
	}
	return {S3ProviderType::S3, absl::AsciiStrToLower(std::string_view {url}.substr(0, scheme_end + 3)),
	        S3UrlSchemeOrigin::ALIAS};
}

std::vector<std::string> S3SecretConfig::DefaultSecretScope(const std::string &secret_type) {
	if (secret_type == S3_SECRET_TYPE) {
		return {"s3://", "s3n://", "s3a://"};
	}
	if (secret_type == R2_SECRET_TYPE) {
		return {"r2://"};
	}
	if (secret_type == GCS_SECRET_TYPE) {
		return {"gcs://", "gs://"};
	}
	if (secret_type == AWS_SECRET_TYPE) {
		return {""};
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Unknown secret type found in httpfs extension: '", secret_type, "'"));
}

void S3SecretConfig::SetSecretNamedParameters(const std::string &secret_type, CreateSecretFunction &function) {
	if (secret_type == S3_SECRET_TYPE) {
		function.named_parameters["sse_c_key"] = LogicalType::VARCHAR;
	} else if (secret_type == R2_SECRET_TYPE) {
		function.named_parameters["account_id"] = LogicalType::VARCHAR;
	} else if (secret_type == GCS_SECRET_TYPE) {
		function.named_parameters["bearer_token"] = LogicalType::VARCHAR;
		function.named_parameters["user_project"] = LogicalType::VARCHAR;
	}
}

void S3SecretConfig::ApplySecretDefaults(const CreateSecretInput &input, KeyValueSecret &secret) {
	if (input.type != R2_SECRET_TYPE) {
		return;
	}
	auto account_id = input.options.find("account_id");
	if (account_id == input.options.end()) {
		return;
	}
	secret.secret_map["endpoint"] = absl::StrCat(account_id->second.ToString(), ".r2.cloudflarestorage.com");
	secret.secret_map["url_style"] = "path";
}

bool S3SecretConfig::TryApplySecretOption(const CreateSecretInput &input, const std::string &name, const Value &value,
                                          KeyValueSecret &secret) {
	if (name == "sse_c_key" && input.type == S3_SECRET_TYPE) {
		auto sse_customer_key = S3SSECustomerKey::Create(value.ToString());
		secret.secret_map["sse_c_key"] = sse_customer_key.GetKey();
		secret.redact_keys.insert("sse_c_key");
		return true;
	}
	if (name == "account_id" && input.type == R2_SECRET_TYPE) {
		return true;
	}
	if (name == "bearer_token" && input.type == GCS_SECRET_TYPE) {
		secret.secret_map["bearer_token"] = value.ToString();
		secret.redact_keys.insert("bearer_token");
		return true;
	}
	if (name == "user_project" && input.type == GCS_SECRET_TYPE) {
		secret.secret_map["user_project"] = value.ToString();
		return true;
	}
	return false;
}

S3Provider::S3Provider() : S3Provider(S3ProviderMatch {S3ProviderType::S3, "s3://"}, S3CompatibilityProfile::S3) {
}

S3Provider::S3Provider(S3ProviderMatch route_p, S3CompatibilityProfile profile_p)
    : route(std::move(route_p)), profile(profile_p) {
}

S3AuthType S3Provider::GetAuthType(const S3AuthParams &auth_params) const {
	auto &credentials = auth_params.GetCredentials();
	if (GetType() == S3ProviderType::GCS && !credentials.oauth2_bearer_token.empty()) {
		return S3AuthType::BEARER;
	}
	if (credentials.secret_access_key.empty() && credentials.access_key_id.empty()) {
		return S3AuthType::ANONYMOUS;
	}
	return S3AuthType::SIGV4;
}

static bool EndpointIsR2(const NormalizedS3Endpoint &endpoint) {
	static constexpr std::string_view R2_ENDPOINT_SUFFIX = ".r2.cloudflarestorage.com";
	const std::string_view host = endpoint.GetHost();
	if (!host.ends_with(R2_ENDPOINT_SUFFIX)) {
		return false;
	}
	const auto prefix = host.substr(0, host.size() - R2_ENDPOINT_SUFFIX.size());
	auto separator = prefix.find('.');
	if (prefix.empty() || separator == 0) {
		return false;
	}
	if (separator == std::string::npos) {
		return true;
	}
	auto jurisdiction = prefix.substr(separator + 1);
	return jurisdiction == "eu" || jurisdiction == "us" || jurisdiction == "fedramp";
}

S3Provider S3Provider::Resolve(S3ProviderMatch route, const NormalizedS3Endpoint &endpoint) {
	auto profile = S3CompatibilityProfile::S3;
	if (route.type == S3ProviderType::GCS) {
		profile = S3CompatibilityProfile::GCS;
	} else if (route.type == S3ProviderType::R2 || EndpointIsR2(endpoint)) {
		profile = S3CompatibilityProfile::R2;
	}
	return S3Provider(std::move(route), profile);
}

static S3MultipartUploadPolicy DefaultMultipartUploadPolicy() {
	static constexpr idx_t MIB = 1024ULL * 1024ULL;
	static constexpr idx_t GIB = 1024ULL * MIB;
	return {S3MultipartPartSizeStrategy::ADAPTIVE, 5ULL * MIB, 5ULL * GIB, 10000, optional_idx()};
}

static S3MultipartUploadPolicy R2MultipartUploadPolicy() {
	static constexpr idx_t MIB = 1024ULL * 1024ULL;
	static constexpr idx_t GIB = 1024ULL * MIB;
	static constexpr idx_t MAXIMUM_PART_SIZE = 5ULL * GIB - 5ULL * MIB;
	static constexpr idx_t MAXIMUM_OBJECT_SIZE = 5ULL * 1024ULL * GIB - 5ULL * GIB;
	return {S3MultipartPartSizeStrategy::FIXED, 8ULL * MIB, MAXIMUM_PART_SIZE, 10000, MAXIMUM_OBJECT_SIZE};
}

S3MultipartUploadPolicy S3Provider::GetMultipartUploadPolicy() const {
	if (profile == S3CompatibilityProfile::R2) {
		return R2MultipartUploadPolicy();
	}
	return DefaultMultipartUploadPolicy();
}

idx_t S3Provider::GetBulkDeleteMaxBatchSize() const {
	return profile == S3CompatibilityProfile::R2 ? 700 : 1000;
}

bool S3Provider::SupportsSSECustomerKey() const {
	return profile == S3CompatibilityProfile::S3;
}

bool S3Provider::SupportsFullObjectChecksum() const {
	return profile == S3CompatibilityProfile::S3;
}

std::string S3Provider::GetBadRequestError(const S3AuthParams &auth_params, std::string_view correct_region) const {
	if (profile != S3CompatibilityProfile::S3) {
		return {};
	}
	auto &credentials = auth_params.GetCredentials();
	const bool has_region = !credentials.region.empty();
	const bool has_correct_region = !correct_region.empty();
	return absl::StrCat("\n\nBad Request - this can be caused by the S3 region being set incorrectly.",
	                    has_region ? "\n* Provided region is: \"" : "\n* No region is provided.", credentials.region,
	                    has_region ? "\"" : "", has_correct_region ? "\n* Correct region is: \"" : "", correct_region,
	                    has_correct_region ? "\"" : "");
}

std::string S3Provider::GetAuthError(const S3AuthParams &auth_params) const {
	auto &credentials = auth_params.GetCredentials();
	const bool no_keys = credentials.secret_access_key.empty() && credentials.access_key_id.empty();
	if (GetType() == S3ProviderType::GCS) {
		std::string_view detail = "\n* HMAC credentials were provided but authentication failed."
		                          "\n* Ensure your HMAC key_id and secret are correct.";
		if (credentials.oauth2_bearer_token.empty() && no_keys) {
			detail = "\n* No credentials provided."
			         "\n* For OAuth2: CREATE SECRET (TYPE GCS, bearer_token 'your-token')"
			         "\n* For HMAC: CREATE SECRET (TYPE GCS, key_id 'key', secret 'secret')";
		} else if (!credentials.oauth2_bearer_token.empty()) {
			detail = "\n* Bearer token was provided but authentication failed."
			         "\n* Ensure your OAuth2 token is valid and not expired.";
		}
		return absl::StrCat("\n\nAuthentication Failure - GCS authentication failed.", detail);
	}
	if (GetType() == S3ProviderType::R2) {
		return absl::StrCat("\n\nAuthentication Failure - R2 authentication failed.",
		                    no_keys ? "\n* No credentials are provided."
		                              "\n* Create an R2 secret with account_id, key_id, and secret."
		                            : "\n* Credentials were provided, but they did not work.");
	}
	return absl::StrCat(
	    "\n\nAuthentication Failure - this is usually caused by invalid or missing credentials.",
	    no_keys ? "\n* No credentials are provided." : "\n* Credentials are provided, but they did not work.",
	    "\n* Configure credentials with CREATE SECRET (TYPE S3, key_id 'your-key', secret 'your-secret', "
	    "region 'your-region').");
}

bool S3Provider::operator==(const S3Provider &other) const {
	return route.type == other.route.type && route.prefix == other.route.prefix && route.origin == other.route.origin &&
	       profile == other.profile;
}

} // namespace duckdb
