#include "iresearch/postgres/postgres_oauth.hpp"
#include "iresearch/main/client_context.hpp"

#include <cstdlib>
#include <string>

namespace duckdb {

//! Managed by SetThreadLocalOAuthTokenFromSessionOption
static thread_local std::string oauth_token;

static void SecureZero(void *ptr, size_t len) {
	volatile unsigned char *p = (volatile unsigned char *)ptr;
	while (len--) {
		*p++ = 0;
	}
}

OAuthTokenHolder::~OAuthTokenHolder() {
	if (!oauth_token.empty()) {
		SecureZero(&oauth_token[0], oauth_token.length());
		oauth_token.clear();
	}
}

std::string PostgresOAuthToken() {
	if (!oauth_token.empty()) {
		return oauth_token;
	}
	const char *env_token = std::getenv("PGOAUTHTOKEN");
	return env_token ? std::string(env_token) : std::string();
}

OAuthTokenHolder SetThreadLocalOAuthTokenFromSessionOption(ClientContext &ctx) {
	Value val;
	if (ctx.TryGetCurrentSetting("pg_oauth_token", val) && !val.IsNull()) {
		std::string token = StringValue::Get(val);
		oauth_token = std::string(token.data(), token.length());
	}
	return OAuthTokenHolder();
}

} // namespace duckdb
