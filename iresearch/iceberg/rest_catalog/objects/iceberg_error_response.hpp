
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/error_model.hpp"

namespace duckdb {
namespace rest_api_objects {

class IcebergErrorResponse {
public:
	IcebergErrorResponse();
	IcebergErrorResponse(const IcebergErrorResponse &) = delete;
	IcebergErrorResponse &operator=(const IcebergErrorResponse &) = delete;
	IcebergErrorResponse(IcebergErrorResponse &&) = default;
	IcebergErrorResponse &operator=(IcebergErrorResponse &&) = default;

public:
	// Deserialization
	static IcebergErrorResponse FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	IcebergErrorResponse Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	ErrorModel _error;
};

} // namespace rest_api_objects
} // namespace duckdb
