
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/base_update.hpp"
#include "iresearch/iceberg/rest_catalog/objects/snapshot_reference.hpp"

namespace duckdb {
namespace rest_api_objects {

class SetSnapshotRefUpdate {
public:
	SetSnapshotRefUpdate();
	SetSnapshotRefUpdate(const SetSnapshotRefUpdate &) = delete;
	SetSnapshotRefUpdate &operator=(const SetSnapshotRefUpdate &) = delete;
	SetSnapshotRefUpdate(SetSnapshotRefUpdate &&) = default;
	SetSnapshotRefUpdate &operator=(SetSnapshotRefUpdate &&) = default;

public:
	// Deserialization
	static SetSnapshotRefUpdate FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	SetSnapshotRefUpdate Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	BaseUpdate base_update;
	SnapshotReference snapshot_reference;
	string ref_name;
};

} // namespace rest_api_objects
} // namespace duckdb
