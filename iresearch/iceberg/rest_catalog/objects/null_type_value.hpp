
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class NullTypeValue {
public:
	NullTypeValue();
	NullTypeValue(const NullTypeValue &) = delete;
	NullTypeValue &operator=(const NullTypeValue &) = delete;
	NullTypeValue(NullTypeValue &&) = default;
	NullTypeValue &operator=(NullTypeValue &&) = default;

public:
	// Deserialization
	static NullTypeValue FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	NullTypeValue Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	void *value;
};

} // namespace rest_api_objects
} // namespace duckdb
