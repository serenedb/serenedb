#include "iresearch/httpfs/s3/s3_url.hpp"

#include "iresearch/common/string_util.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

std::string S3Url::Decode(std::string_view input) {
	return StringUtil::URLDecode(input, true);
}

std::string S3Url::Encode(std::string_view input, S3URLEncodeMode mode) {
	return StringUtil::URLEncode(input, mode == S3URLEncodeMode::QUERY_COMPONENT);
}

static bool GetQueryParam(std::string_view key, std::string &param, irs::containers::NodeHashMap<std::string, std::string> &query_params) {
	auto found_param = query_params.find(key);
	if (found_param == query_params.end()) {
		return false;
	}
	param = std::move(found_param->second);
	query_params.erase(found_param);
	return true;
}

irs::containers::NodeHashMap<std::string, std::string> S3Url::ParseQueryParameters(std::string_view url_query_param) {
	irs::containers::NodeHashMap<std::string, std::string> result;
	idx_t offset = 0;
	while (offset <= url_query_param.size()) {
		auto separator = url_query_param.find('&', offset);
		auto parameter_end = separator == std::string::npos ? url_query_param.size() : separator;
		auto equals = url_query_param.find('=', offset);
		if (equals == std::string::npos || equals > parameter_end) {
			equals = parameter_end;
		}
		if (equals > offset) {
			auto key = Decode(url_query_param.substr(offset, equals - offset));
			auto value_offset = equals == parameter_end ? parameter_end : equals + 1;
			auto value = Decode(url_query_param.substr(value_offset, parameter_end - value_offset));
			if (!result.emplace(key, std::move(value)).second) {
				throw IOException("Duplicate S3 URL query parameter '%s'", key);
			}
		}
		if (separator == std::string::npos) {
			break;
		}
		offset = separator + 1;
	}
	return result;
}

void S3Url::ReadQueryParams(std::string_view url_query_param, S3AuthConfig &config) {
	if (url_query_param.empty()) {
		return;
	}

	auto query_params = ParseQueryParameters(url_query_param);
	auto &credentials = config.credentials;
	auto &request_options = config.request_options;

	GetQueryParam("s3_region", credentials.region, query_params);
	GetQueryParam("s3_access_key_id", credentials.access_key_id, query_params);
	GetQueryParam("s3_secret_access_key", credentials.secret_access_key, query_params);
	GetQueryParam("s3_session_token", credentials.session_token, query_params);
	auto found_param = query_params.find("s3_use_ssl");
	if (found_param != query_params.end()) {
		if (found_param->second == "true") {
			config.use_ssl = true;
		} else if (found_param->second == "false") {
			config.use_ssl = false;
		} else {
			throw IOException("Incorrect setting found for s3_use_ssl, allowed values are: 'true' or 'false'");
		}
		query_params.erase(found_param);
	}
	std::string endpoint;
	if (GetQueryParam("s3_endpoint", endpoint, query_params)) {
		config.endpoint = std::move(endpoint);
		config.endpoint_mode = absl::StripAsciiWhitespace(config.endpoint).empty() ? S3EndpointMode::AUTOMATIC
		                                                                           : S3EndpointMode::EXPLICIT;
	}
	GetQueryParam("s3_url_style", config.url_style, query_params);
	auto found_requester_pays_param = query_params.find("s3_requester_pays");
	if (found_requester_pays_param != query_params.end()) {
		if (found_requester_pays_param->second == "true") {
			request_options.requester_pays = true;
		} else if (found_requester_pays_param->second == "false") {
			request_options.requester_pays = false;
		} else {
			throw IOException("Incorrect setting found for s3_requester_pays, allowed values are: 'true' or 'false'");
		}
		query_params.erase(found_requester_pays_param);
	}
	std::string sse_c_key;
	if (GetQueryParam("s3_sse_c_key", sse_c_key, query_params)) {
		if (sse_c_key.empty()) {
			// An empty override clears any key configured through a secret.
			request_options.sse_customer_key.reset();
		} else {
			// Base64 keys contain '+', which URL decoding turns into a space unless it was percent-encoded.
			// A valid key never contains a space, so restore the '+' before validating.
			absl::c_replace(sse_c_key, ' ', '+');
			try {
				request_options.sse_customer_key = S3SSECustomerKey::Create(sse_c_key);
			} catch (const irs::SqlException &ex) {
				if (ex.Error().errcode != ERRCODE_INVALID_PARAMETER_VALUE) {
					throw;
				}
				throw IOException("Incorrect setting found for s3_sse_c_key, expected a base64-encoded 256-bit key "
				                  "(percent-encode '+' as %2B, '/' as %2F and '=' as %3D)");
			}
		}
	}
	if (config.route.type == S3ProviderType::GCS) {
		GetQueryParam("gcs_user_project", request_options.user_project, query_params);
	}
	// Validate object selection without storing it in authentication parameters.
	S3Provider::ParseObjectVersion(config.route.type, query_params);
	if (!query_params.empty()) {
		const bool gcs = config.route.type == S3ProviderType::GCS;
		throw IOException(
		    "Invalid query parameters found. Supported parameters are:\n%s",
		    absl::StrCat("'s3_region', 's3_access_key_id', 's3_secret_access_key', 's3_session_token',\n's3_endpoint', "
		                 "'s3_url_style', 's3_use_ssl', 's3_requester_pays', 's3_sse_c_key', '",
		                 S3Provider::GetVersionParameterName(HTTPObjectVersionType::S3_VERSION_ID), "'",
		                 gcs ? ", 'gcs_user_project', '" : "",
		                 gcs ? S3Provider::GetVersionParameterName(HTTPObjectVersionType::GCS_GENERATION) : "",
		                 gcs ? "'" : ""));
	}
}

void S3Url::ApplyAuthQueryParameters(std::string_view url, S3AuthConfig &config) {
	if (config.compatibility_mode) {
		return;
	}
	auto question_pos = url.find_first_of('?');
	if (question_pos != std::string::npos) {
		ReadQueryParams(url.substr(question_pos + 1), config);
	}
}

std::string S3Url::GetDisplayUrl(const std::string &url, const S3AuthParams &params) {
	if (params.GetURLParams().compatibility_mode) {
		return url;
	}
	auto query_position = url.find('?');
	return query_position == std::string::npos ? url : url.substr(0, query_position);
}

ParsedS3Url S3Url::Parse(const std::string &url, const S3AuthParams &params) {
	std::string prefix, host, bucket, key, encoded_path, encoded_bucket_path, query_string;

	auto &route = params.GetProvider().GetRoute();
	prefix = route.prefix;
	D_ASSERT(absl::StartsWithIgnoreCase(url, prefix));
	auto prefix_end_pos = url.find("//") + 2;
	auto slash_pos = url.find('/', prefix_end_pos);
	if (slash_pos == std::string::npos) {
		throw IOException("URL needs to contain a '/' after the host");
	}
	bucket = url.substr(prefix_end_pos, slash_pos - prefix_end_pos);
	if (bucket.empty()) {
		throw IOException("URL needs to contain a bucket name");
	}

	if (params.GetURLParams().compatibility_mode) {
		// In url compatibility mode, we will ignore any special chars, so query param strings are disabled
		key = url.substr(slash_pos);
	} else {
		// Parse query parameters
		auto question_pos = url.find_first_of('?');
		if (question_pos != std::string::npos) {
			query_string = url.substr(question_pos + 1);
		}

		if (!query_string.empty()) {
			key = url.substr(slash_pos, question_pos - slash_pos);
		} else {
			key = url.substr(slash_pos);
		}
	}

	if (key.empty()) {
		throw IOException("URL needs to contain key");
	}

	// Derived host and path based on the normalized endpoint
	auto &url_params = params.GetURLParams();
	host = url_params.endpoint.GetAuthority();
	const std::string_view base_path = url_params.endpoint.GetBasePath();
	for (idx_t i = 0; i < base_path.size(); i++) {
		if (base_path[i] == '%' && i + 2 < base_path.size()) {
			encoded_path.append(base_path, i, 3);
			i += 2;
		} else {
			encoded_path += Encode(base_path.substr(i, 1), S3URLEncodeMode::PATH);
		}
	}

	// Update host and path according to the url style
	// See https://docs.aws.amazon.com/AmazonS3/latest/userguide/VirtualHosting.html
	auto url_style = url_params.style;
	bool use_vhost = url_style == S3URLStyle::VIRTUAL_HOSTED;
	if (use_vhost && url_params.endpoint.IsIPv6()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("IPv6 S3 endpoints require path-style URLs"));
	}
	// A bucket name containing periods (.) is not addressable vhost-style over TLS. Fallback to path style url
	bool use_path = url_style == S3URLStyle::PATH ||
	                (use_vhost && url_params.endpoint.UsesSSL() && bucket.find('.') != std::string::npos);
	if (!use_path && use_vhost) {
		host = absl::StrCat(bucket, ".", host);
	}
	const std::string_view bucket_separator = use_path ? "/" : "";
	const auto encoded_bucket = use_path ? Encode(bucket, S3URLEncodeMode::PATH) : std::string();
	encoded_bucket_path = absl::StrCat(encoded_path, bucket_separator, encoded_bucket, "/");

	// Append key (including leading slash) to the path
	absl::StrAppend(&encoded_path, bucket_separator, encoded_bucket, Encode(key, S3URLEncodeMode::PATH));

	// Remove leading slash from key
	key.erase(0, 1);

	ParsedS3Url result;
	if (!query_string.empty()) {
		auto query_params = ParseQueryParameters(query_string);
		result.object_version = S3Provider::ParseObjectVersion(route.type, query_params);
	}
	result.prefix = std::move(prefix);
	result.bucket = std::move(bucket);
	result.key = std::move(key);
	result.query_string = std::move(query_string);
	result.host = std::move(host);
	result.encoded_path = std::move(encoded_path);
	result.encoded_bucket_path = std::move(encoded_bucket_path);
	result.use_ssl = url_params.endpoint.UsesSSL();
	return result;
}

const std::string &ParsedS3Url::GetPrefix() const {
	return prefix;
}

const std::string &ParsedS3Url::GetBucket() const {
	return bucket;
}

const std::string &ParsedS3Url::GetKey() const {
	return key;
}

const std::string &ParsedS3Url::GetQueryString() const {
	return query_string;
}

const HTTPObjectVersion &ParsedS3Url::GetObjectVersion() const {
	return object_version;
}

std::string ParsedS3Url::GetHTTPUrl(std::string_view http_query_string) const {
	return BuildHTTPUrl(encoded_path, http_query_string);
}

std::string ParsedS3Url::GetBucketHTTPUrl(std::string_view http_query_string) const {
	return BuildHTTPUrl(encoded_bucket_path, http_query_string);
}

const std::string &ParsedS3Url::GetHost() const {
	return host;
}

const std::string &ParsedS3Url::GetEncodedPath() const {
	return encoded_path;
}

const std::string &ParsedS3Url::GetEncodedBucketPath() const {
	return encoded_bucket_path;
}

std::string ParsedS3Url::BuildHTTPUrl(std::string_view request_path, std::string_view http_query_string) const {
	return absl::StrCat(use_ssl ? "https://" : "http://", host, request_path, http_query_string.empty() ? "" : "?",
	                    http_query_string);
}

} // namespace duckdb
