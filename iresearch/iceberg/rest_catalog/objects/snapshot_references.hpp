
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/snapshot_reference.hpp"

namespace duckdb {
namespace rest_api_objects {

class SnapshotReferences {
public:
	SnapshotReferences();
	SnapshotReferences(const SnapshotReferences &) = delete;
	SnapshotReferences &operator=(const SnapshotReferences &) = delete;
	SnapshotReferences(SnapshotReferences &&) = default;
	SnapshotReferences &operator=(SnapshotReferences &&) = default;

public:
	// Deserialization
	static SnapshotReferences FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	SnapshotReferences Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	case_insensitive_map_t<SnapshotReference> additional_properties;
};

} // namespace rest_api_objects
} // namespace duckdb
