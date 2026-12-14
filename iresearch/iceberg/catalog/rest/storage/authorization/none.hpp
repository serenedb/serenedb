#pragma once

#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"

namespace duckdb {

class NoneAuthorization : public IcebergAuthorization {
public:
	static constexpr const IcebergAuthorizationType TYPE = IcebergAuthorizationType::NONE;

public:
	NoneAuthorization(AttachedDatabase &db);

public:
	static std::unique_ptr<IcebergAuthorization> FromAttachOptions(AttachedDatabase &db, IcebergAttachOptions &input);
	std::unique_ptr<HTTPResponse> Request(RequestType request_type, ClientContext &context,
	                                 const IRCEndpointBuilder &endpoint_builder, HTTPHeaders &headers,
	                                 const std::string &data = "") override;
};

} // namespace duckdb
