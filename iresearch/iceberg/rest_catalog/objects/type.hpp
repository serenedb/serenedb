
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/list_type.hpp"
#include "iresearch/iceberg/rest_catalog/objects/map_type.hpp"
#include "iresearch/iceberg/rest_catalog/objects/primitive_type.hpp"
#include "iresearch/iceberg/rest_catalog/objects/struct_type.hpp"

namespace duckdb {
namespace rest_api_objects {

class Type {
public:
	Type();
	Type(const Type &) = delete;
	Type &operator=(const Type &) = delete;
	Type(Type &&) = default;
	Type &operator=(Type &&) = default;

public:
	// Deserialization
	static Type FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	Type Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	optional<PrimitiveType> primitive_type;
	optional<StructType> struct_type;
	optional<ListType> list_type;
	optional<MapType> map_type;
};

} // namespace rest_api_objects
} // namespace duckdb
