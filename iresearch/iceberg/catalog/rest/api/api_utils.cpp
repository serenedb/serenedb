#include "iresearch/iceberg/catalog/rest/api/api_utils.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/http_util.hpp"
#include "iresearch/common/http_transport_manager.hpp"
#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database.hpp"

namespace duckdb {

std::unique_ptr<HTTPResponse> APIUtils::Request(RequestType request_type, ClientContext &context,
                                           const IRCEndpointBuilder &endpoint_builder, HTTPHeaders &headers,
                                           const std::string &data) {
	auto &db = DatabaseInstance::GetDatabase(context);
	std::string request_url = AddHttpHostIfMissing(endpoint_builder.GetURLEncoded());

	auto session = db.config.GetHTTPTransportManager().CreateSession(context, request_url);
	auto &params = session.Parameters();

	switch (request_type) {
	case RequestType::GET_REQUEST: {
		GetRequestInfo get_request(request_url, headers, params, nullptr, nullptr);
		return session.Request(get_request);
	}
	case RequestType::DELETE_REQUEST: {
		DeleteRequestInfo delete_request(request_url, headers, params);
		return session.Request(delete_request);
	}
	case RequestType::POST_REQUEST: {
		PostRequestInfo post_request(request_url, headers, params, reinterpret_cast<const_data_ptr_t>(data.data()),
		                             data.size());
		auto response = session.Request(post_request);
		response->body = post_request.buffer_out;
		return response;
	}
	case RequestType::HEAD_REQUEST: {
		HeadRequestInfo head_request(request_url, headers, params);
		return session.Request(head_request);
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Cannot make request of type ", magic_enum::enum_name(request_type)));
	}
}

} // namespace duckdb
