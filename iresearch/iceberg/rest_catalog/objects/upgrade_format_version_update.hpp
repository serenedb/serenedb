
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/base_update.hpp"

namespace duckdb {
namespace rest_api_objects {

class UpgradeFormatVersionUpdate {
public:
	UpgradeFormatVersionUpdate();
	UpgradeFormatVersionUpdate(const UpgradeFormatVersionUpdate &) = delete;
	UpgradeFormatVersionUpdate &operator=(const UpgradeFormatVersionUpdate &) = delete;
	UpgradeFormatVersionUpdate(UpgradeFormatVersionUpdate &&) = default;
	UpgradeFormatVersionUpdate &operator=(UpgradeFormatVersionUpdate &&) = default;

public:
	// Deserialization
	static UpgradeFormatVersionUpdate FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	UpgradeFormatVersionUpdate Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	BaseUpdate base_update;
	int32_t format_version;
};

} // namespace rest_api_objects
} // namespace duckdb
