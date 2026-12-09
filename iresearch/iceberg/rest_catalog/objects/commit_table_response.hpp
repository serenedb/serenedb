
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/table_metadata.hpp"

namespace duckdb {
namespace rest_api_objects {

class CommitTableResponse {
public:
	CommitTableResponse();
	CommitTableResponse(const CommitTableResponse &) = delete;
	CommitTableResponse &operator=(const CommitTableResponse &) = delete;
	CommitTableResponse(CommitTableResponse &&) = default;
	CommitTableResponse &operator=(CommitTableResponse &&) = default;

public:
	// Deserialization
	static CommitTableResponse FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	CommitTableResponse Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string metadata_location;
	TableMetadata metadata;
};

} // namespace rest_api_objects
} // namespace duckdb
