
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/sqlview_representation.hpp"

namespace duckdb {
namespace rest_api_objects {

class ViewRepresentation {
public:
	ViewRepresentation();
	ViewRepresentation(const ViewRepresentation &) = delete;
	ViewRepresentation &operator=(const ViewRepresentation &) = delete;
	ViewRepresentation(ViewRepresentation &&) = default;
	ViewRepresentation &operator=(ViewRepresentation &&) = default;

public:
	// Deserialization
	static ViewRepresentation FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	ViewRepresentation Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	optional<SQLViewRepresentation> sqlview_representation;
};

} // namespace rest_api_objects
} // namespace duckdb
