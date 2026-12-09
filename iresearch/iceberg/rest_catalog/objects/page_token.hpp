
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class PageToken {
public:
	PageToken();
	PageToken(const PageToken &) = delete;
	PageToken &operator=(const PageToken &) = delete;
	PageToken(PageToken &&) = default;
	PageToken &operator=(PageToken &&) = default;

public:
	// Deserialization
	static PageToken FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	PageToken Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
