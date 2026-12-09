
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/metric_result.hpp"

namespace duckdb {
namespace rest_api_objects {

class Metrics {
public:
	Metrics();
	Metrics(const Metrics &) = delete;
	Metrics &operator=(const Metrics &) = delete;
	Metrics(Metrics &&) = default;
	Metrics &operator=(Metrics &&) = default;

public:
	// Deserialization
	static Metrics FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	Metrics Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	case_insensitive_map_t<MetricResult> additional_properties;
};

} // namespace rest_api_objects
} // namespace duckdb
