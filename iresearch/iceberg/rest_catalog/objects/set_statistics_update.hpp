
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/base_update.hpp"
#include "iresearch/iceberg/rest_catalog/objects/statistics_file.hpp"

namespace duckdb {
namespace rest_api_objects {

class SetStatisticsUpdate {
public:
	SetStatisticsUpdate();
	SetStatisticsUpdate(const SetStatisticsUpdate &) = delete;
	SetStatisticsUpdate &operator=(const SetStatisticsUpdate &) = delete;
	SetStatisticsUpdate(SetStatisticsUpdate &&) = default;
	SetStatisticsUpdate &operator=(SetStatisticsUpdate &&) = default;

public:
	// Deserialization
	static SetStatisticsUpdate FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	SetStatisticsUpdate Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	BaseUpdate base_update;
	StatisticsFile statistics;
	optional<int64_t> snapshot_id;
};

} // namespace rest_api_objects
} // namespace duckdb
