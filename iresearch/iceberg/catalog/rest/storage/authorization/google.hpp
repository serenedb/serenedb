#pragma once

#include "iresearch/iceberg/catalog/rest/storage/authorization/oauth2.hpp"

namespace duckdb {

class GoogleAuthorization : public OAuth2Authorization {
public:
	static constexpr const char *DEFAULT_TOKEN_URI = "https://oauth2.googleapis.com/token";
	static constexpr const char *DEFAULT_SCOPE = "https://www.googleapis.com/auth/cloud-platform";

	enum class Mode : uint8_t { SERVICE_ACCOUNT, METADATA_SERVER };

	//! Resolved minting configuration: in SERVICE_ACCOUNT mode token_uri is Google's oauth endpoint,
	//! in METADATA_SERVER mode it is the metadata server's token URL
	struct Config {
		Mode mode = Mode::METADATA_SERVER;
		std::string client_email;
		std::string private_key;
		std::string private_key_id;
		std::string token_uri = DEFAULT_TOKEN_URI;
		std::string scope = DEFAULT_SCOPE;
	};

public:
	GoogleAuthorization(AttachedDatabase &db, Config config);

public:
	static std::unique_ptr<BaseSecret> CreateCatalogSecretFunction(ClientContext &context, CreateSecretInput &input);
	static void SetCatalogSecretParameters(CreateSecretFunction &function);
	static std::unique_ptr<GoogleAuthorization> FromSecret(AttachedDatabase &db, ClientContext &context,
	                                                  const KeyValueSecret &secret);

protected:
	bool CanRefreshUnlocked() const override ABSL_EXCLUSIVE_LOCKS_REQUIRED(token_mutex);
	void RefreshAccessTokenUnlocked(ClientContext &context) override ABSL_EXCLUSIVE_LOCKS_REQUIRED(token_mutex);

private:
	Config config;
};

} // namespace duckdb
