
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class Type;

class ListType {
public:
	ListType();
	ListType(const ListType &) = delete;
	ListType &operator=(const ListType &) = delete;
	ListType(ListType &&) = default;
	ListType &operator=(ListType &&) = default;

public:
	// Deserialization
	static ListType FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	ListType Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string type;
	int32_t element_id;
	unique_ptr<Type> element;
	bool element_required;
};

} // namespace rest_api_objects
} // namespace duckdb
