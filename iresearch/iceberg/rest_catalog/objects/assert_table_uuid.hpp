
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class AssertTableUUID {
public:
	AssertTableUUID();
	AssertTableUUID(const AssertTableUUID &) = delete;
	AssertTableUUID &operator=(const AssertTableUUID &) = delete;
	AssertTableUUID(AssertTableUUID &&) = default;
	AssertTableUUID &operator=(AssertTableUUID &&) = default;

public:
	// Deserialization
	static AssertTableUUID FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	AssertTableUUID Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string type;
	string uuid;
};

} // namespace rest_api_objects
} // namespace duckdb
