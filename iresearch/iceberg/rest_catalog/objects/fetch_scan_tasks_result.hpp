
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/scan_tasks.hpp"

namespace duckdb {
namespace rest_api_objects {

class FetchScanTasksResult {
public:
	FetchScanTasksResult();
	FetchScanTasksResult(const FetchScanTasksResult &) = delete;
	FetchScanTasksResult &operator=(const FetchScanTasksResult &) = delete;
	FetchScanTasksResult(FetchScanTasksResult &&) = default;
	FetchScanTasksResult &operator=(FetchScanTasksResult &&) = default;

public:
	// Deserialization
	static FetchScanTasksResult FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FetchScanTasksResult Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	ScanTasks scan_tasks;
};

} // namespace rest_api_objects
} // namespace duckdb
