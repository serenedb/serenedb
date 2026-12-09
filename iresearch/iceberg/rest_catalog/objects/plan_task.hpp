
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class PlanTask {
public:
	PlanTask();
	PlanTask(const PlanTask &) = delete;
	PlanTask &operator=(const PlanTask &) = delete;
	PlanTask(PlanTask &&) = default;
	PlanTask &operator=(PlanTask &&) = default;

public:
	// Deserialization
	static PlanTask FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	PlanTask Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
