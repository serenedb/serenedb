
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class FileFormat {
public:
	FileFormat();
	FileFormat(const FileFormat &) = delete;
	FileFormat &operator=(const FileFormat &) = delete;
	FileFormat(FileFormat &&) = default;
	FileFormat &operator=(FileFormat &&) = default;

public:
	// Deserialization
	static FileFormat FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FileFormat Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
