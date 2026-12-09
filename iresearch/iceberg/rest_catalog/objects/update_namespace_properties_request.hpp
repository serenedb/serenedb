
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class UpdateNamespacePropertiesRequest {
public:
	UpdateNamespacePropertiesRequest();
	UpdateNamespacePropertiesRequest(const UpdateNamespacePropertiesRequest &) = delete;
	UpdateNamespacePropertiesRequest &operator=(const UpdateNamespacePropertiesRequest &) = delete;
	UpdateNamespacePropertiesRequest(UpdateNamespacePropertiesRequest &&) = default;
	UpdateNamespacePropertiesRequest &operator=(UpdateNamespacePropertiesRequest &&) = default;

public:
	// Deserialization
	static UpdateNamespacePropertiesRequest FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	UpdateNamespacePropertiesRequest Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	optional<vector<string>> removals;
	optional<case_insensitive_map_t<string>> updates;
};

} // namespace rest_api_objects
} // namespace duckdb
