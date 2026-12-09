
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/delete_file.hpp"
#include "iresearch/iceberg/rest_catalog/objects/file_scan_task.hpp"
#include "iresearch/iceberg/rest_catalog/objects/plan_task.hpp"

namespace duckdb {
namespace rest_api_objects {

class ScanTasks {
public:
	ScanTasks();
	ScanTasks(const ScanTasks &) = delete;
	ScanTasks &operator=(const ScanTasks &) = delete;
	ScanTasks(ScanTasks &&) = default;
	ScanTasks &operator=(ScanTasks &&) = default;

public:
	// Deserialization
	static ScanTasks FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	ScanTasks Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	optional<vector<DeleteFile>> delete_files;
	optional<vector<FileScanTask>> file_scan_tasks;
	optional<vector<PlanTask>> plan_tasks;
};

} // namespace rest_api_objects
} // namespace duckdb
