
#pragma once

#include "iresearch/duckdb.hpp"
#include "iresearch/common/json_document.hpp"

#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"

namespace duckdb {
class IcebergSchemaEntry;
class IcebergTransaction;

class ICUtils {
public:
	static JSONValue GetErrorMessage(const std::string &api_result, std::unique_ptr<JSONDocument> &out_doc);
	static std::unique_ptr<JSONDocument> APIResultToDoc(const std::string &api_result);
	//! Log the body of a REST POST, honouring 'iceberg_logging_post_body_truncate_limit'.
	static void LogPostBody(ClientContext &context, const IRCEndpointBuilder &url_builder, const std::string &body);
};

} // namespace duckdb
