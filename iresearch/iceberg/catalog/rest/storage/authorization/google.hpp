#pragma once

#include "iresearch/cloud/token.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/oauth2.hpp"

#include <memory>

namespace duckdb {

class GoogleAuthorization : public OAuth2Authorization {
public:
	GoogleAuthorization(AttachedDatabase &db, std::shared_ptr<irs::cloud::TokenSource> source);

public:
	static std::unique_ptr<BaseSecret> CreateCatalogSecretFunction(ClientContext &context, CreateSecretInput &input);
	static void SetCatalogSecretParameters(CreateSecretFunction &function);
	static std::unique_ptr<GoogleAuthorization> FromSecret(AttachedDatabase &db, ClientContext &context,
	                                                  const KeyValueSecret &secret);
	irs::http::Response Request(irs::http::Method method, ClientContext &context,
	                            const IRCEndpointBuilder &endpoint_builder, irs::http::HeaderMap &headers,
	                            const std::string &data = "") override;

private:
	std::shared_ptr<irs::cloud::TokenSource> source;
};

} // namespace duckdb
