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
#include "iresearch/http/client.hpp"

#include "iresearch/iceberg/catalog/rest/api/url_utils.hpp"
#include "iresearch/iceberg/catalog/rest/storage/aws.hpp"
#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"

namespace duckdb {

class APIUtils {
public:
	static irs::http::Response Request(irs::http::Method method, ClientContext &context,
	                                   const IRCEndpointBuilder &endpoint_builder, irs::http::HeaderMap &headers,
	                                   const std::string &data);
	static irs::http::Response Send(irs::http::Method method, ClientContext &context, const std::string &url,
	                                irs::http::HeaderMap &headers, const std::string &data);
};

} // namespace duckdb
