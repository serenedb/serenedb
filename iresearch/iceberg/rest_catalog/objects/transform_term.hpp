
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/reference.hpp"
#include "iresearch/iceberg/rest_catalog/objects/transform.hpp"

namespace duckdb {
namespace rest_api_objects {

class TransformTerm {
public:
	TransformTerm();
	TransformTerm(const TransformTerm &) = delete;
	TransformTerm &operator=(const TransformTerm &) = delete;
	TransformTerm(TransformTerm &&) = default;
	TransformTerm &operator=(TransformTerm &&) = default;

public:
	// Deserialization
	static TransformTerm FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	TransformTerm Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string type;
	Transform transform;
	Reference term;
};

} // namespace rest_api_objects
} // namespace duckdb
