
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/table_identifier.hpp"
#include "iresearch/iceberg/rest_catalog/objects/table_requirement.hpp"
#include "iresearch/iceberg/rest_catalog/objects/table_update.hpp"

namespace duckdb {
namespace rest_api_objects {

class CommitTableRequest {
public:
	CommitTableRequest();
	CommitTableRequest(const CommitTableRequest &) = delete;
	CommitTableRequest &operator=(const CommitTableRequest &) = delete;
	CommitTableRequest(CommitTableRequest &&) = default;
	CommitTableRequest &operator=(CommitTableRequest &&) = default;

public:
	// Deserialization
	static CommitTableRequest FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	CommitTableRequest Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	vector<TableRequirement> requirements;
	vector<TableUpdate> updates;
	optional<TableIdentifier> identifier;
};

} // namespace rest_api_objects
} // namespace duckdb
