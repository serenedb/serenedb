
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class PlanStatus {
public:
	PlanStatus();
	PlanStatus(const PlanStatus &) = delete;
	PlanStatus &operator=(const PlanStatus &) = delete;
	PlanStatus(PlanStatus &&) = default;
	PlanStatus &operator=(PlanStatus &&) = default;

public:
	// Deserialization
	static PlanStatus FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	PlanStatus Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
