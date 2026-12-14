#pragma once

#include "iresearch/common/http_util.hpp"
#include <string>
#include "iresearch/main/client_context.hpp"
#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"

namespace duckdb {

//! A SigV4-signed request to an AWS-hosted Iceberg REST catalog. Signing is done here with
//! duckdb_mbedtls and the request goes out over duckdb's HTTPUtil, so this needs nothing from
//! aws-sdk-cpp.
class AWSInput {
public:
	std::unique_ptr<HTTPResponse> Request(RequestType request_type, ClientContext &context, HTTPHeaders &headers,
	                                 const std::string &data);

	//! The path that goes into the SigV4 canonical request. Mirrors
	//! Aws::Http::URI::GetURLEncodedPath: every byte outside A-Za-z0-9-_.~ is percent-encoded,
	//! and no segments at all yields "/".
	std::string CanonicalPath() const;
	//! The path that goes on the wire. Mirrors Aws::Http::URI::GetURLEncodedPathRFC3986 in the
	//! non-RFC mode the SDK defaults to, which additionally leaves $ & , : = @ unescaped -- and
	//! mirrors GetURIString in emitting nothing at all when there are no segments.
	//!
	//! That this differs from CanonicalPath() is the SDK's behaviour, not an oversight here:
	//! iceberg has always signed one encoding and sent the other. Changing it is a separate
	//! decision from removing the SDK, so it is preserved verbatim.
	std::string WirePath() const;
	//! "" when there are no parameters, otherwise "?k=v&k2=v2" in insertion order. Callers must
	//! add parameters in the order SigV4 signs them; nothing sorts them here. Both the wire URL
	//! and the canonical request use this same string, as they did with the SDK.
	std::string QueryString() const;
	//! The URL to send to: scheme, authority, wire path, query string.
	std::string URL() const;

public:
	//! The scheme to use for this request, defaults to HTTPS
	bool use_https = true;
	std::string authority;
	std::vector<std::string> path_segments;
	std::vector<std::pair<std::string, std::string>> query_string_parameters;

	//! Provider credentials
	std::string key_id;
	std::string secret;
	std::string session_token;
	//! Signer input
	std::string service;
	std::string region;
};

} // namespace duckdb
