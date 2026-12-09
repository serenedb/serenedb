
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/base_update.hpp"
#include "iresearch/iceberg/rest_catalog/objects/sort_order.hpp"

namespace duckdb {
namespace rest_api_objects {

class AddSortOrderUpdate {
public:
	AddSortOrderUpdate();
	AddSortOrderUpdate(const AddSortOrderUpdate &) = delete;
	AddSortOrderUpdate &operator=(const AddSortOrderUpdate &) = delete;
	AddSortOrderUpdate(AddSortOrderUpdate &&) = default;
	AddSortOrderUpdate &operator=(AddSortOrderUpdate &&) = default;

public:
	// Deserialization
	static AddSortOrderUpdate FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	AddSortOrderUpdate Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	BaseUpdate base_update;
	SortOrder sort_order;
};

} // namespace rest_api_objects
} // namespace duckdb
