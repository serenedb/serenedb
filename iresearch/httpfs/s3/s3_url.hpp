#pragma once

#include "iresearch/httpfs/s3/s3_auth.hpp"
#include "iresearch/httpfs/http/http_object_version.hpp"

namespace duckdb {

class ParsedS3Url {
	friend struct S3Url;

private:
	ParsedS3Url() = default;

public:
	//! Logical S3 URL
	const std::string &GetPrefix() const;
	const std::string &GetBucket() const;
	const std::string &GetKey() const;
	const std::string &GetQueryString() const;
	const HTTPObjectVersion &GetObjectVersion() const;

	//! HTTP request target
	std::string GetHTTPUrl(std::string_view http_query_string = {}) const;
	std::string GetBucketHTTPUrl(std::string_view http_query_string = {}) const;
	const std::string &GetHost() const;
	const std::string &GetEncodedPath() const;
	const std::string &GetEncodedBucketPath() const;

private:
	std::string BuildHTTPUrl(std::string_view request_path, std::string_view http_query_string) const;

private:
	//! Logical S3 URL
	std::string prefix;
	std::string bucket;
	std::string key;
	std::string query_string;

	//! Explicit object version, independent of credentials and endpoint routing
	HTTPObjectVersion object_version;

	//! HTTP request target
	std::string host;
	std::string encoded_path;
	std::string encoded_bucket_path;
	bool use_ssl = true;
};

enum class S3URLEncodeMode : uint8_t { PATH, QUERY_COMPONENT };

struct S3Url {
	static std::string Decode(std::string_view input);
	static std::string Encode(std::string_view input, S3URLEncodeMode mode);
	static void ApplyAuthQueryParameters(std::string_view url, S3AuthConfig &config);
	static ParsedS3Url Parse(const std::string &url, const S3AuthParams &params);
	static std::string GetDisplayUrl(const std::string &url, const S3AuthParams &params);

private:
	static irs::containers::NodeHashMap<std::string, std::string> ParseQueryParameters(std::string_view url_query_param);
	static void ReadQueryParams(std::string_view url_query_param, S3AuthConfig &config);
};

} // namespace duckdb
