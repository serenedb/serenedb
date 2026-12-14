//===----------------------------------------------------------------------===//
//                         DuckDB
//
// api_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/printer.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/http_util.hpp"

#include "iresearch/iceberg/catalog/rest/api/url_utils.hpp"
#include "iresearch/iceberg/catalog/rest/storage/aws.hpp"
#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"

namespace duckdb {

class APIUtils {
public:
	static std::unique_ptr<HTTPResponse> Request(RequestType request_type, ClientContext &context,
	                                        const IRCEndpointBuilder &endpoint_builder, HTTPHeaders &headers,
	                                        const std::string &data);
};

} // namespace duckdb
