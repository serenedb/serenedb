
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class CatalogObjectIdentifier {
public:
	CatalogObjectIdentifier();
	CatalogObjectIdentifier(const CatalogObjectIdentifier &) = delete;
	CatalogObjectIdentifier &operator=(const CatalogObjectIdentifier &) = delete;
	CatalogObjectIdentifier(CatalogObjectIdentifier &&) = default;
	CatalogObjectIdentifier &operator=(CatalogObjectIdentifier &&) = default;

public:
	// Deserialization
	static CatalogObjectIdentifier FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	CatalogObjectIdentifier Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	vector<string> value;
};

} // namespace rest_api_objects
} // namespace duckdb
