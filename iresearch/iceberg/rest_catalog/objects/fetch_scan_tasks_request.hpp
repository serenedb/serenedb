
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/plan_task.hpp"

namespace duckdb {
namespace rest_api_objects {

class FetchScanTasksRequest {
public:
	FetchScanTasksRequest();
	FetchScanTasksRequest(const FetchScanTasksRequest &) = delete;
	FetchScanTasksRequest &operator=(const FetchScanTasksRequest &) = delete;
	FetchScanTasksRequest(FetchScanTasksRequest &&) = default;
	FetchScanTasksRequest &operator=(FetchScanTasksRequest &&) = default;

public:
	// Deserialization
	static FetchScanTasksRequest FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FetchScanTasksRequest Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	PlanTask plan_task;
};

} // namespace rest_api_objects
} // namespace duckdb
