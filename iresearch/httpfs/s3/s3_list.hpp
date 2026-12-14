#pragma once

#include "iresearch/httpfs/s3/s3_request.hpp"
#include "iresearch/httpfs/s3/s3_xml_response.hpp"

namespace duckdb {

enum class S3ListMode : uint8_t { FLAT, HIERARCHICAL };

struct AWSListObjectV2 {
	static S3ListObjectsV2Result Request(EncryptionUtil &encryption_util, HTTPRequestSession &session,
	                                     const std::string &path, const std::string &continuation_token, S3ListMode mode,
	                                     optional_idx max_keys = optional_idx(),
	                                     optional_ptr<const std::string> prefix = nullptr);
	static void AppendFileList(const S3ListObjectsV2Result &response, std::vector<OpenFileInfo> &result,
	                           bool markers = false);
};

} // namespace duckdb
