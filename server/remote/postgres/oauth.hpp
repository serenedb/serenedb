//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_oauth.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/database/engine.hpp"
#include "server/session/client_context.hpp"

namespace duckdb {

struct OAuthTokenHolder {
	~OAuthTokenHolder();
};

std::string PostgresOAuthToken();

//! Gets the 'oauth_token' value from the 'pg_oauth_token option',
//! sets it to a thread-local var to be available to new connections;
//! should be called at all call sites that are about to open the new connection.
OAuthTokenHolder SetThreadLocalOAuthTokenFromSessionOption(ClientContext &ctx);

} // namespace duckdb
