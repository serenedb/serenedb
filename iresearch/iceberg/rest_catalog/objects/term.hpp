
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/reference.hpp"
#include "iresearch/iceberg/rest_catalog/objects/transform_term.hpp"

namespace duckdb {
namespace rest_api_objects {

class Term {
public:
	Term();
	Term(const Term &) = delete;
	Term &operator=(const Term &) = delete;
	Term(Term &&) = default;
	Term &operator=(Term &&) = default;

public:
	// Deserialization
	static Term FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	Term Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	optional<Reference> reference;
	optional<TransformTerm> transform_term;
};

} // namespace rest_api_objects
} // namespace duckdb
