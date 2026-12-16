#pragma once

#include "iresearch/main/secret/secret.hpp"
#include "iresearch/common/http_util.hpp"

#include "iresearch/iceberg/iceberg_attach.hpp"
#include "iresearch/iceberg/catalog/rest/api/catalog_utils.hpp"
#include "iresearch/iceberg/catalog/rest/api/url_utils.hpp"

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
	virtual std::unique_ptr<HTTPResponse> Request(RequestType request_type, ClientContext &context,
	                                         const IRCEndpointBuilder &endpoint_builder, HTTPHeaders &headers,
	                                         const std::string &data = "") = 0;

public:
	template <class TARGET>
	TARGET &Cast() {
		if (type != TARGET::TYPE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Failed to cast IcebergAuthorization to type - IcebergAuthorization type mismatch"));
		}
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		if (type != TARGET::TYPE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Failed to cast IcebergAuthorization to type - IcebergAuthorization type mismatch"));
		}
		return reinterpret_cast<const TARGET &>(*this);
	}

public:
	AttachedDatabase &db;
	IcebergAuthorizationType type;
	irs::containers::NodeHashMap<std::string, std::string> extra_http_headers;
};

} // namespace duckdb
