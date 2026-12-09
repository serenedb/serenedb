
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/storage_credential.hpp"
#include "iresearch/iceberg/rest_catalog/objects/table_metadata.hpp"

namespace duckdb {
namespace rest_api_objects {

class LoadTableResult {
public:
	LoadTableResult();
	LoadTableResult(const LoadTableResult &) = delete;
	LoadTableResult &operator=(const LoadTableResult &) = delete;
	LoadTableResult(LoadTableResult &&) = default;
	LoadTableResult &operator=(LoadTableResult &&) = default;

public:
	// Deserialization
	static LoadTableResult FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	LoadTableResult Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	TableMetadata metadata;
	optional<string> metadata_location;
	optional<case_insensitive_map_t<string>> config;
	optional<vector<StorageCredential>> storage_credentials;
};

} // namespace rest_api_objects
} // namespace duckdb
