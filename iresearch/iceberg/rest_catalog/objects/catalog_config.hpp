
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class CatalogConfig {
public:
	CatalogConfig();
	CatalogConfig(const CatalogConfig &) = delete;
	CatalogConfig &operator=(const CatalogConfig &) = delete;
	CatalogConfig(CatalogConfig &&) = default;
	CatalogConfig &operator=(CatalogConfig &&) = default;

public:
	// Deserialization
	static CatalogConfig FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	CatalogConfig Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	case_insensitive_map_t<string> defaults;
	case_insensitive_map_t<string> overrides;
	optional<vector<string>> endpoints;
	optional<string> idempotency_key_lifetime;
};

} // namespace rest_api_objects
} // namespace duckdb
