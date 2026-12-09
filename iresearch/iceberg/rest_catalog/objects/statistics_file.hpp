
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/blob_metadata.hpp"

namespace duckdb {
namespace rest_api_objects {

class StatisticsFile {
public:
	StatisticsFile();
	StatisticsFile(const StatisticsFile &) = delete;
	StatisticsFile &operator=(const StatisticsFile &) = delete;
	StatisticsFile(StatisticsFile &&) = default;
	StatisticsFile &operator=(StatisticsFile &&) = default;

public:
	// Deserialization
	static StatisticsFile FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	StatisticsFile Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	int64_t snapshot_id;
	string statistics_path;
	int64_t file_size_in_bytes;
	int64_t file_footer_size_in_bytes;
	vector<BlobMetadata> blob_metadata;
};

} // namespace rest_api_objects
} // namespace duckdb
