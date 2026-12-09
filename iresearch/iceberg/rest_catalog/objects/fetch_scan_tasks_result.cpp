
#include "iresearch/iceberg/rest_catalog/objects/fetch_scan_tasks_result.hpp"

#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/json_utils.hpp"
#include "iresearch/iceberg/rest_catalog/objects/list.hpp"

namespace duckdb {
namespace rest_api_objects {

FetchScanTasksResult::FetchScanTasksResult() {
}

FetchScanTasksResult FetchScanTasksResult::FromJSON(JSONValue obj) {
	FetchScanTasksResult res;
	auto error = res.TryFromJSON(obj);
	if (!error.empty()) {
		throw InvalidInputException(error);
	}
	return res;
}

FetchScanTasksResult FetchScanTasksResult::Copy() const {
	FetchScanTasksResult res;
	res.scan_tasks = scan_tasks.Copy();
	return res;
}

string FetchScanTasksResult::TryFromJSON(JSONValue obj) {
	string error;
	error = scan_tasks.TryFromJSON(obj);
	if (!error.empty()) {
		return error;
	}
	return "";
}

void FetchScanTasksResult::PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const {
	// Serialize base class: ScanTasks
	scan_tasks.PopulateJSON(writer, obj);
}

JSONMutableValue FetchScanTasksResult::ToJSON(JSONWriter &writer) const {
	auto obj = writer.CreateObject();
	PopulateJSON(writer, obj);
	return obj;
}

} // namespace rest_api_objects
} // namespace duckdb
