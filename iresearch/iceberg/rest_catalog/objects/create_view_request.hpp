
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/schema.hpp"
#include "iresearch/iceberg/rest_catalog/objects/view_version.hpp"

namespace duckdb {
namespace rest_api_objects {

class CreateViewRequest {
public:
	CreateViewRequest();
	CreateViewRequest(const CreateViewRequest &) = delete;
	CreateViewRequest &operator=(const CreateViewRequest &) = delete;
	CreateViewRequest(CreateViewRequest &&) = default;
	CreateViewRequest &operator=(CreateViewRequest &&) = default;

public:
	// Deserialization
	static CreateViewRequest FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	CreateViewRequest Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string name;
	Schema schema;
	ViewVersion view_version;
	case_insensitive_map_t<string> properties;
	optional<string> location;
};

} // namespace rest_api_objects
} // namespace duckdb
