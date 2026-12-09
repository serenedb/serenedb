
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class CounterResult {
public:
	CounterResult();
	CounterResult(const CounterResult &) = delete;
	CounterResult &operator=(const CounterResult &) = delete;
	CounterResult(CounterResult &&) = default;
	CounterResult &operator=(CounterResult &&) = default;

public:
	// Deserialization
	static CounterResult FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	CounterResult Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string unit;
	int64_t value;
};

} // namespace rest_api_objects
} // namespace duckdb
