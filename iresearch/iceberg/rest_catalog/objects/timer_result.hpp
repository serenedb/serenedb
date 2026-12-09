
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class TimerResult {
public:
	TimerResult();
	TimerResult(const TimerResult &) = delete;
	TimerResult &operator=(const TimerResult &) = delete;
	TimerResult(TimerResult &&) = default;
	TimerResult &operator=(TimerResult &&) = default;

public:
	// Deserialization
	static TimerResult FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	TimerResult Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string time_unit;
	int64_t count;
	int64_t total_duration;
};

} // namespace rest_api_objects
} // namespace duckdb
