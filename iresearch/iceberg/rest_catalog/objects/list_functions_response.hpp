
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/catalog_object_identifier.hpp"
#include "iresearch/iceberg/rest_catalog/objects/page_token.hpp"

namespace duckdb {
namespace rest_api_objects {

class ListFunctionsResponse {
public:
	ListFunctionsResponse();
	ListFunctionsResponse(const ListFunctionsResponse &) = delete;
	ListFunctionsResponse &operator=(const ListFunctionsResponse &) = delete;
	ListFunctionsResponse(ListFunctionsResponse &&) = default;
	ListFunctionsResponse &operator=(ListFunctionsResponse &&) = default;

public:
	// Deserialization
	static ListFunctionsResponse FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	ListFunctionsResponse Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	optional<PageToken> next_page_token;
	optional<vector<CatalogObjectIdentifier>> identifiers;
};

} // namespace rest_api_objects
} // namespace duckdb
