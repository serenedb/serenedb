#pragma once

#include "server/remote/iceberg/authorization/authorization.hpp"

namespace duckdb {

class NoneAuthorization : public IcebergAuthorization {
public:
	static constexpr const IcebergAuthorizationType TYPE = IcebergAuthorizationType::NONE;

public:
	NoneAuthorization(AttachedDatabase &db);

public:
	static std::unique_ptr<IcebergAuthorization> FromAttachOptions(AttachedDatabase &db, IcebergAttachOptions &input);
	irs::http::Response Request(irs::http::Method method, ClientContext &context,
	                                 const IRCEndpointBuilder &endpoint_builder, irs::http::HeaderMap &headers,
	                                 const std::string &data = "") override;
};

} // namespace duckdb
