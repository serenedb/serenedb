#pragma once

#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"
#include "iresearch/iceberg/catalog/rest/storage/aws.hpp"

namespace duckdb {

class SIGV4Authorization : public IcebergAuthorization {
public:
	static constexpr const IcebergAuthorizationType TYPE = IcebergAuthorizationType::SIGV4;

public:
	SIGV4Authorization(AttachedDatabase &db);

public:
	static std::unique_ptr<IcebergAuthorization> FromAttachOptions(AttachedDatabase &db, IcebergAttachOptions &input);
	irs::http::Response Request(irs::http::Method method, ClientContext &context,
	                                 const IRCEndpointBuilder &endpoint_builder, irs::http::HeaderMap &headers,
	                                 const std::string &data = "") override;

private:
	AWSInput CreateAWSInput(ClientContext &context, const IRCEndpointBuilder &endpoint_builder);
	std::unique_ptr<SecretEntry> CurrentSecret(ClientContext &context) const;

public:
	std::string secret;
	std::string region;
	//! Optional: override the AWS service name used for SigV4 signing, useful for self-hosted REST catalog services
	std::string sigv4_service;
	//! Optional: override the AWS region used for SigV4 signing, useful for non-AWS endpoints
	std::string sigv4_region;
};

} // namespace duckdb
