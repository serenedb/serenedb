
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/token_type.hpp"

namespace duckdb {
namespace rest_api_objects {

class OAuthTokenExchangeRequest {
public:
	OAuthTokenExchangeRequest();
	OAuthTokenExchangeRequest(const OAuthTokenExchangeRequest &) = delete;
	OAuthTokenExchangeRequest &operator=(const OAuthTokenExchangeRequest &) = delete;
	OAuthTokenExchangeRequest(OAuthTokenExchangeRequest &&) = default;
	OAuthTokenExchangeRequest &operator=(OAuthTokenExchangeRequest &&) = default;

public:
	// Deserialization
	static OAuthTokenExchangeRequest FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	OAuthTokenExchangeRequest Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string grant_type;
	string subject_token;
	TokenType subject_token_type;
	optional<string> scope;
	optional<TokenType> requested_token_type;
	optional<string> actor_token;
	optional<TokenType> actor_token_type;
};

} // namespace rest_api_objects
} // namespace duckdb
