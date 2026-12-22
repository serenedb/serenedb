//===----------------------------------------------------------------------===//
//                         DuckDB
//
// api_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/system/printer.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "server/network/http/client.hpp"

#include "server/remote/iceberg/rest/url_utils.hpp"
#include "server/remote/iceberg/authorization/aws.hpp"
#include "server/remote/iceberg/authorization/authorization.hpp"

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
