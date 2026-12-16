#pragma once

#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"
#include <absl/synchronization/mutex.h>
#include <absl/base/thread_annotations.h>

namespace duckdb {

enum class OAuth2GrantType : uint8_t { CLIENT_CREDENTIALS, REFRESH_TOKEN };

struct OAuth2Credentials {
	explicit OAuth2Credentials(OAuth2GrantType grant_type) : grant_type(grant_type) {
	}
	virtual ~OAuth2Credentials() = default;

	template <class TARGET>
	const TARGET &Cast() const {
		if (grant_type != TARGET::GRANT_TYPE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("OAuth2 credentials grant type mismatch"));
		}
		return static_cast<const TARGET &>(*this);
	}

	const OAuth2GrantType grant_type;

	//! Optional user-supplied headers to forward to the OAuth2 token endpoint
	//! (e.g. `Polaris-Realm` for multi-tenant Polaris catalogs, see issue #978).
	irs::containers::NodeHashMap<std::string, std::string> extra_http_headers;
};

struct ClientCredentials : public OAuth2Credentials {
	static constexpr auto GRANT_TYPE = OAuth2GrantType::CLIENT_CREDENTIALS;

	ClientCredentials(const std::string &client_id, const std::string &client_secret)
	    : OAuth2Credentials(GRANT_TYPE), client_id(client_id), client_secret(client_secret) {
	}

	const std::string client_id;
	const std::string client_secret;
};

struct RefreshTokenCredentials : public OAuth2Credentials {
	static constexpr auto GRANT_TYPE = OAuth2GrantType::REFRESH_TOKEN;

	RefreshTokenCredentials(const ClientCredentials &client_credentials, const std::string &refresh_token)
	    : OAuth2Credentials(GRANT_TYPE), client_credentials(client_credentials), refresh_token(refresh_token) {
	}

	//! Required client authentication for the supported refresh-token flow.
	const ClientCredentials client_credentials;
	const std::string refresh_token;
};

class OAuth2Authorization : public IcebergAuthorization {
public:
	static constexpr const IcebergAuthorizationType TYPE = IcebergAuthorizationType::OAUTH2;

public:
	OAuth2Authorization(AttachedDatabase &db, std::unique_ptr<const OAuth2Credentials> credentials, const std::string &uri,
	                    const std::string &scope, const std::string &default_region = "");

public:
	static std::unique_ptr<OAuth2Authorization> FromAttachOptions(AttachedDatabase &db, ClientContext &context,
	                                                         IcebergAttachOptions &input);
	std::unique_ptr<HTTPResponse> Request(RequestType request_type, ClientContext &context,
	                                 const IRCEndpointBuilder &endpoint_builder, HTTPHeaders &headers,
	                                 const std::string &data = "") override ABSL_LOCKS_EXCLUDED(token_mutex);
	static void SetCatalogSecretParameters(CreateSecretFunction &function);
	static std::unique_ptr<BaseSecret> CreateCatalogSecretFunction(ClientContext &context, CreateSecretInput &input);

public:
	//! OAuth2 configuration (set during construction, immutable after that)
	const std::string uri;
	const std::string scope;
	const std::string default_region;

private:
	//! Token state and grant credentials (protected by token_mutex)
	std::string token ABSL_GUARDED_BY(token_mutex);
	//! Null for a token-only configuration; credential values may be empty.
	std::unique_ptr<const OAuth2Credentials> credentials ABSL_GUARDED_BY(token_mutex);
	int64_t token_expires_at ABSL_GUARDED_BY(token_mutex) = 0;
	int32_t last_expires_in ABSL_GUARDED_BY(token_mutex) = 0;

	bool IsTokenExpiredUnlocked(ClientContext &context) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(token_mutex);

protected:
	//! Helper to update token state from OAuth2 response.
	//! Caller must hold token_mutex, including during initialization.
	void UpdateTokenState(const std::string &new_token, int32_t expires_in, const std::string &new_refresh_token)
	    ABSL_EXCLUSIVE_LOCKS_REQUIRED(token_mutex);

	//! Internal methods -- caller must hold token_mutex
	virtual bool CanRefreshUnlocked() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(token_mutex);
	virtual void RefreshAccessTokenUnlocked(ClientContext &context) ABSL_EXCLUSIVE_LOCKS_REQUIRED(token_mutex);

	//! Mutex to serialize token refresh. Held during check+refresh+copy, released before catalog I/O.
	//! At most one thread refreshes at a time; others queue and re-check expiry after acquiring.
	absl::Mutex token_mutex;
};

} // namespace duckdb
