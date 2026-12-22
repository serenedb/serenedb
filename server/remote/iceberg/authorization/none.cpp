#include "server/remote/iceberg/authorization/none.hpp"

#include "iresearch/types/value.hpp"

#include "server/remote/iceberg/rest/api_utils.hpp"
#include "server/remote/iceberg/catalog/catalog.hpp"

namespace duckdb {

NoneAuthorization::NoneAuthorization(AttachedDatabase &db) : IcebergAuthorization(db, IcebergAuthorizationType::NONE) {
}

std::unique_ptr<IcebergAuthorization> NoneAuthorization::FromAttachOptions(AttachedDatabase &db,
                                                                      IcebergAttachOptions &input) {
	auto result = std::make_unique<NoneAuthorization>(db);

	// Parse extra_http_headers if provided directly in attach options
	if (input.options.count("extra_http_headers")) {
		IcebergAuthorization::ParseExtraHttpHeaders(input.options["extra_http_headers"], result->extra_http_headers);
		input.options.erase("extra_http_headers");
	}

	return std::move(result);
}

irs::http::Response NoneAuthorization::Request(irs::http::Method method, ClientContext &context,
                                                    const IRCEndpointBuilder &endpoint_builder, irs::http::HeaderMap &headers,
                                                    const std::string &data) {
	// Merge extra HTTP headers
	for (auto &entry : extra_http_headers) {
		headers.Insert(entry.first, entry.second);
	}

	return APIUtils::Request(method, context, endpoint_builder, headers, data);
}

} // namespace duckdb
