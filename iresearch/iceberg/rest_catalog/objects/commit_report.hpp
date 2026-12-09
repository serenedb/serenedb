
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/metrics.hpp"

namespace duckdb {
namespace rest_api_objects {

class CommitReport {
public:
	CommitReport();
	CommitReport(const CommitReport &) = delete;
	CommitReport &operator=(const CommitReport &) = delete;
	CommitReport(CommitReport &&) = default;
	CommitReport &operator=(CommitReport &&) = default;

public:
	// Deserialization
	static CommitReport FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	CommitReport Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string table_name;
	int64_t snapshot_id;
	int64_t sequence_number;
	string operation;
	Metrics metrics;
	optional<case_insensitive_map_t<string>> metadata;
};

} // namespace rest_api_objects
} // namespace duckdb
