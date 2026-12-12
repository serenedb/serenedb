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
	const string &GetPrefix() const;
	const string &GetBucket() const;
	const string &GetKey() const;
	const string &GetQueryString() const;
	const HTTPObjectVersion &GetObjectVersion() const;

	//! HTTP request target
	string GetHTTPUrl(std::string_view http_query_string = {}) const;
	string GetBucketHTTPUrl(std::string_view http_query_string = {}) const;
	const string &GetHost() const;
	const string &GetEncodedPath() const;
	const string &GetEncodedBucketPath() const;

private:
	string BuildHTTPUrl(std::string_view request_path, std::string_view http_query_string) const;

private:
	//! Logical S3 URL
	string prefix;
	string bucket;
	string key;
	string query_string;

	//! Explicit object version, independent of credentials and endpoint routing
	HTTPObjectVersion object_version;

	//! HTTP request target
	string host;
	string encoded_path;
	string encoded_bucket_path;
	bool use_ssl = true;
};

enum class S3URLEncodeMode : uint8_t { PATH, QUERY_COMPONENT };

struct S3Url {
	static string Decode(std::string_view input);
	static string Encode(std::string_view input, S3URLEncodeMode mode);
	static void ApplyAuthQueryParameters(std::string_view url, S3AuthConfig &config);
	static ParsedS3Url Parse(const string &url, const S3AuthParams &params);
	static string GetDisplayUrl(const string &url, const S3AuthParams &params);

private:
	static unordered_map<string, string> ParseQueryParameters(std::string_view url_query_param);
	static void ReadQueryParams(std::string_view url_query_param, S3AuthConfig &config);
};

} // namespace duckdb
