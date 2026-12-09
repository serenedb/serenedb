
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/data_file.hpp"

namespace duckdb {
namespace rest_api_objects {

class Expression;

class FileScanTask {
public:
	FileScanTask();
	FileScanTask(const FileScanTask &) = delete;
	FileScanTask &operator=(const FileScanTask &) = delete;
	FileScanTask(FileScanTask &&) = default;
	FileScanTask &operator=(FileScanTask &&) = default;

public:
	// Deserialization
	static FileScanTask FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FileScanTask Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	DataFile data_file;
	optional<vector<int32_t>> delete_file_references;
	unique_ptr<Expression> residual_filter;
};

} // namespace rest_api_objects
} // namespace duckdb
