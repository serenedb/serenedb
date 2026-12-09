
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class AssertCreate {
public:
	AssertCreate();
	AssertCreate(const AssertCreate &) = delete;
	AssertCreate &operator=(const AssertCreate &) = delete;
	AssertCreate(AssertCreate &&) = default;
	AssertCreate &operator=(AssertCreate &&) = default;

public:
	// Deserialization
	static AssertCreate FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	AssertCreate Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string type;
};

} // namespace rest_api_objects
} // namespace duckdb
