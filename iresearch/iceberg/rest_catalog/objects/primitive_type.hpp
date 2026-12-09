
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class PrimitiveType {
public:
	PrimitiveType();
	PrimitiveType(const PrimitiveType &) = delete;
	PrimitiveType &operator=(const PrimitiveType &) = delete;
	PrimitiveType(PrimitiveType &&) = default;
	PrimitiveType &operator=(PrimitiveType &&) = default;

public:
	// Deserialization
	static PrimitiveType FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	PrimitiveType Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
