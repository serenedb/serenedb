
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/multi_valued_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class RemoteSignRequest {
public:
	RemoteSignRequest();
	RemoteSignRequest(const RemoteSignRequest &) = delete;
	RemoteSignRequest &operator=(const RemoteSignRequest &) = delete;
	RemoteSignRequest(RemoteSignRequest &&) = default;
	RemoteSignRequest &operator=(RemoteSignRequest &&) = default;

public:
	// Deserialization
	static RemoteSignRequest FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	RemoteSignRequest Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string region;
	string uri;
	string method;
	MultiValuedMap headers;
	optional<case_insensitive_map_t<string>> properties;
	optional<string> body;
	optional<string> provider;
};

} // namespace rest_api_objects
} // namespace duckdb
