
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/multi_valued_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class RemoteSignResult {
public:
	RemoteSignResult();
	RemoteSignResult(const RemoteSignResult &) = delete;
	RemoteSignResult &operator=(const RemoteSignResult &) = delete;
	RemoteSignResult(RemoteSignResult &&) = default;
	RemoteSignResult &operator=(RemoteSignResult &&) = default;

public:
	// Deserialization
	static RemoteSignResult FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	RemoteSignResult Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string uri;
	MultiValuedMap headers;
};

} // namespace rest_api_objects
} // namespace duckdb
