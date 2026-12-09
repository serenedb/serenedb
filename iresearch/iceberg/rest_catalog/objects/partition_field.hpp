
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/transform.hpp"

namespace duckdb {
namespace rest_api_objects {

class PartitionField {
public:
	PartitionField();
	PartitionField(const PartitionField &) = delete;
	PartitionField &operator=(const PartitionField &) = delete;
	PartitionField(PartitionField &&) = default;
	PartitionField &operator=(PartitionField &&) = default;

public:
	// Deserialization
	static PartitionField FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	PartitionField Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	int32_t source_id;
	Transform transform;
	string name;
	optional<int32_t> field_id;
};

} // namespace rest_api_objects
} // namespace duckdb
