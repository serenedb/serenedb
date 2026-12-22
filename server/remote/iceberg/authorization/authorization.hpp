#pragma once

#include "server/catalog/secret/secret.hpp"
#include "server/network/http/client.hpp"

#include "server/remote/iceberg/attach.hpp"
#include "server/remote/iceberg/rest/catalog_utils.hpp"
#include "server/remote/iceberg/rest/url_utils.hpp"

namespace duckdb {

struct IcebergAuthorization {
public:
	IcebergAuthorization(AttachedDatabase &db, IcebergAuthorizationType type) : db(db), type(type) {
	}
	virtual ~IcebergAuthorization() {
	}

public:
	static IcebergAuthorizationType TypeFromString(const std::string &type);

	static void ParseExtraHttpHeaders(const Value &headers_value, irs::containers::NodeHashMap<std::string, std::string> &out_headers);

public:
	virtual irs::http::Response Request(irs::http::Method method, ClientContext &context,
	                                         const IRCEndpointBuilder &endpoint_builder, irs::http::HeaderMap &headers,
	                                         const std::string &data = "") = 0;

public:
	template <class TARGET>
	TARGET &Cast() {
		if (type != TARGET::TYPE) {
			throw InternalException("Failed to cast IcebergAuthorization to type - IcebergAuthorization type mismatch");
		}
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		if (type != TARGET::TYPE) {
			throw InternalException("Failed to cast IcebergAuthorization to type - IcebergAuthorization type mismatch");
		}
		return reinterpret_cast<const TARGET &>(*this);
	}

public:
	AttachedDatabase &db;
	IcebergAuthorizationType type;
	irs::containers::NodeHashMap<std::string, std::string> extra_http_headers;
};

} // namespace duckdb
