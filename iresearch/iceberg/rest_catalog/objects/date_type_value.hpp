
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class DateTypeValue {
public:
	DateTypeValue();
	DateTypeValue(const DateTypeValue &) = delete;
	DateTypeValue &operator=(const DateTypeValue &) = delete;
	DateTypeValue(DateTypeValue &&) = default;
	DateTypeValue &operator=(DateTypeValue &&) = default;

public:
	// Deserialization
	static DateTypeValue FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	DateTypeValue Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
