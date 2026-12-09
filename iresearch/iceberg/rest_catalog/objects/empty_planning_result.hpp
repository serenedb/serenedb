
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/plan_status.hpp"

namespace duckdb {
namespace rest_api_objects {

class EmptyPlanningResult {
public:
	EmptyPlanningResult();
	EmptyPlanningResult(const EmptyPlanningResult &) = delete;
	EmptyPlanningResult &operator=(const EmptyPlanningResult &) = delete;
	EmptyPlanningResult(EmptyPlanningResult &&) = default;
	EmptyPlanningResult &operator=(EmptyPlanningResult &&) = default;

public:
	// Deserialization
	static EmptyPlanningResult FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	EmptyPlanningResult Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	PlanStatus status;
};

} // namespace rest_api_objects
} // namespace duckdb
