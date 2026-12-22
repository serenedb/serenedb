#include "server/remote/iceberg/rest/api_utils.hpp"

#include "iresearch/utils/error/exception.hpp"
#include "server/network/http/client.hpp"
#include "server/network/http/client_settings.hpp"
#include "server/session/client_context_file_opener.hpp"

namespace duckdb {

irs::http::Response APIUtils::Request(irs::http::Method method, ClientContext &context,
                                      const IRCEndpointBuilder &endpoint_builder, irs::http::HeaderMap &headers,
                                      const std::string &data) {
	return Send(method, context, AddHttpHostIfMissing(endpoint_builder.GetURLEncoded()), headers, data);
}

irs::http::Response APIUtils::Send(irs::http::Method method, ClientContext &context, const std::string &url,
                                   irs::http::HeaderMap &headers, const std::string &data) {
	ClientContextFileOpener opener(context);
	FileOpenerInfo info;
	info.file_path = url;
	const std::span<const char> body {data};
	auto response = irs::http::Fetch({.method = method,
	                                  .url = url,
	                                  .headers = headers.View(),
	                                  .body = data.empty() ? std::span<const std::span<const char>> {}
	                                                       : std::span<const std::span<const char>> {&body, 1}},
	                                 irs::http::ReadOptions(&opener, &info));
	if (response.status == 0) {
		throw IOException("%s error for HTTP %s to '%s'", response.error, std::string(irs::http::MethodName(method)), url);
	}
	return response;
}

} // namespace duckdb
