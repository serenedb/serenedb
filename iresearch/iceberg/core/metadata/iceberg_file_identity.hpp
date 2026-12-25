#pragma once

#include <optional>
#include <string>

#include <functional>

namespace duckdb {

//! Identifies a file or an individual deletion-vector blob within a Puffin file.
//! An absent offset identifies an ordinary data or delete file, not every blob at that path.
struct IcebergFileIdentity {
	IcebergFileIdentity(const std::string &file_path, std::optional<int64_t> content_offset = std::nullopt)
	    : file_path(file_path), content_offset(content_offset) {
	}

	bool operator==(const IcebergFileIdentity &other) const {
		return file_path == other.file_path && content_offset == other.content_offset;
	}

	std::string file_path;
	std::optional<int64_t> content_offset;
};

struct IcebergFileIdentityHash {
	size_t operator()(const IcebergFileIdentity &identity) const {
		return std::hash<std::string>()(identity.file_path) ^
		       (identity.content_offset ? std::hash<int64_t>()(*identity.content_offset) : 0);
	}
};

} // namespace duckdb
