
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class Namespace {
public:
	Namespace();
	Namespace(const Namespace &) = delete;
	Namespace &operator=(const Namespace &) = delete;
	Namespace(Namespace &&) = default;
	Namespace &operator=(Namespace &&) = default;

public:
	// Deserialization
	static Namespace FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	Namespace Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	vector<string> value;
};

} // namespace rest_api_objects
} // namespace duckdb
