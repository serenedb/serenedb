
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/base_update.hpp"

namespace duckdb {
namespace rest_api_objects {

class RemoveStatisticsUpdate {
public:
	RemoveStatisticsUpdate();
	RemoveStatisticsUpdate(const RemoveStatisticsUpdate &) = delete;
	RemoveStatisticsUpdate &operator=(const RemoveStatisticsUpdate &) = delete;
	RemoveStatisticsUpdate(RemoveStatisticsUpdate &&) = default;
	RemoveStatisticsUpdate &operator=(RemoveStatisticsUpdate &&) = default;

public:
	// Deserialization
	static RemoveStatisticsUpdate FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	RemoveStatisticsUpdate Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	BaseUpdate base_update;
	int64_t snapshot_id;
};

} // namespace rest_api_objects
} // namespace duckdb
