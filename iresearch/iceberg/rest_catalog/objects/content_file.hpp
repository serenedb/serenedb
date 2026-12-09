
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/binary_type_value.hpp"
#include "iresearch/iceberg/rest_catalog/objects/file_format.hpp"
#include "iresearch/iceberg/rest_catalog/objects/primitive_type_value.hpp"

namespace duckdb {
namespace rest_api_objects {

class ContentFile {
public:
	ContentFile();
	ContentFile(const ContentFile &) = delete;
	ContentFile &operator=(const ContentFile &) = delete;
	ContentFile(ContentFile &&) = default;
	ContentFile &operator=(ContentFile &&) = default;

public:
	// Deserialization
	static ContentFile FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	ContentFile Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	int32_t spec_id;
	vector<PrimitiveTypeValue> partition;
	string content;
	string file_path;
	FileFormat file_format;
	int64_t file_size_in_bytes;
	int64_t record_count;
	optional<BinaryTypeValue> key_metadata;
	optional<vector<int64_t>> split_offsets;
	optional<int32_t> sort_order_id;
};

} // namespace rest_api_objects
} // namespace duckdb
