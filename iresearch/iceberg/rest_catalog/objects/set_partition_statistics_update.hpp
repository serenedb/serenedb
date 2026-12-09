
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/base_update.hpp"
#include "iresearch/iceberg/rest_catalog/objects/partition_statistics_file.hpp"

namespace duckdb {
namespace rest_api_objects {

class SetPartitionStatisticsUpdate {
public:
	SetPartitionStatisticsUpdate();
	SetPartitionStatisticsUpdate(const SetPartitionStatisticsUpdate &) = delete;
	SetPartitionStatisticsUpdate &operator=(const SetPartitionStatisticsUpdate &) = delete;
	SetPartitionStatisticsUpdate(SetPartitionStatisticsUpdate &&) = default;
	SetPartitionStatisticsUpdate &operator=(SetPartitionStatisticsUpdate &&) = default;

public:
	// Deserialization
	static SetPartitionStatisticsUpdate FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	SetPartitionStatisticsUpdate Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	BaseUpdate base_update;
	PartitionStatisticsFile partition_statistics;
};

} // namespace rest_api_objects
} // namespace duckdb
