
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/base_update.hpp"

namespace duckdb {
namespace rest_api_objects {

class RemoveEncryptionKeyUpdate {
public:
	RemoveEncryptionKeyUpdate();
	RemoveEncryptionKeyUpdate(const RemoveEncryptionKeyUpdate &) = delete;
	RemoveEncryptionKeyUpdate &operator=(const RemoveEncryptionKeyUpdate &) = delete;
	RemoveEncryptionKeyUpdate(RemoveEncryptionKeyUpdate &&) = default;
	RemoveEncryptionKeyUpdate &operator=(RemoveEncryptionKeyUpdate &&) = default;

public:
	// Deserialization
	static RemoveEncryptionKeyUpdate FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	RemoveEncryptionKeyUpdate Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	BaseUpdate base_update;
	string key_id;
};

} // namespace rest_api_objects
} // namespace duckdb
