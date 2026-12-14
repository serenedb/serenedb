#pragma once

#include "iresearch/common/common.hpp"

namespace duckdb {

enum class S3XMLResponseType : uint8_t { UNKNOWN, MULTIPART_INITIALIZATION, MULTIPART_COMPLETION, ERROR };

struct S3XMLResponse {
	S3XMLResponseType type = S3XMLResponseType::UNKNOWN;
	std::string upload_id;
	std::string etag;
	std::string error_code;
	std::string error_message;
	std::string error_access_key_id;
};

struct S3XMLError {
	std::string code;
	std::string message;
	std::string access_key_id;
};

struct S3ListObjectsV2Object {
	std::string key;
	std::string last_modified;
	std::string etag;
	std::string size;
};

struct S3ListObjectsV2Result {
	std::vector<S3ListObjectsV2Object> objects;
	std::vector<std::string> common_prefixes;
	std::string continuation_token;
	//! Retries admitted for HTTP 429 or 503 responses.
	idx_t throttled_retries = 0;
};

struct S3DeleteObjectsError {
	std::string key;
	std::string code;
	std::string message;
};

struct S3DeleteObjectsResult {
	std::vector<S3DeleteObjectsError> errors;
};

struct S3CompletedPart {
	std::string etag;
};

struct S3XMLResponseParser {
	static bool TryParse(const std::string &input, S3XMLResponse &response);
	static bool TryParseError(const std::string &input, S3XMLError &error);
	static bool TryParseListObjectsV2(const std::string &input, S3ListObjectsV2Result &result);
	static bool TryParseDeleteObjects(const std::string &input, S3DeleteObjectsResult &result);
};

struct S3XMLWriter {
	static std::string EscapeText(std::string_view text);
	static std::string WriteDeleteObjectsRequest(const std::vector<std::string> &keys, idx_t begin, idx_t end);
	static std::string WriteCompleteMultipartUploadRequest(const std::vector<S3CompletedPart> &parts);
};

} // namespace duckdb
