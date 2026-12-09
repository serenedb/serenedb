
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/base_update.hpp"

namespace duckdb {
namespace rest_api_objects {

class AssignUUIDUpdate {
public:
	AssignUUIDUpdate();
	AssignUUIDUpdate(const AssignUUIDUpdate &) = delete;
	AssignUUIDUpdate &operator=(const AssignUUIDUpdate &) = delete;
	AssignUUIDUpdate(AssignUUIDUpdate &&) = default;
	AssignUUIDUpdate &operator=(AssignUUIDUpdate &&) = default;

public:
	// Deserialization
	static AssignUUIDUpdate FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	AssignUUIDUpdate Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	BaseUpdate base_update;
	string uuid;
};

} // namespace rest_api_objects
} // namespace duckdb
