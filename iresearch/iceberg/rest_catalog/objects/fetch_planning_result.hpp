
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/completed_planning_result.hpp"
#include "iresearch/iceberg/rest_catalog/objects/empty_planning_result.hpp"
#include "iresearch/iceberg/rest_catalog/objects/failed_planning_result.hpp"

namespace duckdb {
namespace rest_api_objects {

class FetchPlanningResult {
public:
	FetchPlanningResult();
	FetchPlanningResult(const FetchPlanningResult &) = delete;
	FetchPlanningResult &operator=(const FetchPlanningResult &) = delete;
	FetchPlanningResult(FetchPlanningResult &&) = default;
	FetchPlanningResult &operator=(FetchPlanningResult &&) = default;

public:
	// Deserialization
	static FetchPlanningResult FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FetchPlanningResult Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	optional<CompletedPlanningResult> completed_planning_result;
	optional<FailedPlanningResult> failed_planning_result;
	optional<EmptyPlanningResult> empty_planning_result;
};

} // namespace rest_api_objects
} // namespace duckdb
