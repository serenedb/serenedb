
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class AssertViewUUID {
public:
	AssertViewUUID();
	AssertViewUUID(const AssertViewUUID &) = delete;
	AssertViewUUID &operator=(const AssertViewUUID &) = delete;
	AssertViewUUID(AssertViewUUID &&) = default;
	AssertViewUUID &operator=(AssertViewUUID &&) = default;

public:
	// Deserialization
	static AssertViewUUID FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	AssertViewUUID Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string type;
	string uuid;
};

} // namespace rest_api_objects
} // namespace duckdb
