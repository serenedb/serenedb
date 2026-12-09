
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/namespace.hpp"

namespace duckdb {
namespace rest_api_objects {

class GetNamespaceResponse {
public:
	GetNamespaceResponse();
	GetNamespaceResponse(const GetNamespaceResponse &) = delete;
	GetNamespaceResponse &operator=(const GetNamespaceResponse &) = delete;
	GetNamespaceResponse(GetNamespaceResponse &&) = default;
	GetNamespaceResponse &operator=(GetNamespaceResponse &&) = default;

public:
	// Deserialization
	static GetNamespaceResponse FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	GetNamespaceResponse Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	Namespace _namespace;
	optional<case_insensitive_map_t<string>> properties;
};

} // namespace rest_api_objects
} // namespace duckdb
