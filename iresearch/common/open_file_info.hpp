//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/open_file_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include <memory>
#include <optional>
#include "iresearch/common/types/value.hpp"

namespace duckdb {

struct ExtendedOpenFileInfo {
	irs::containers::NodeHashMap<std::string, Value> options;
	optional_idx file_size;
	std::optional<timestamp_t> last_modified;
	std::optional<std::string> etag;
	std::optional<bool> directory;
	std::string indexed_by;
	std::optional<uint32_t> indexed_tail;

public:
	//! Read an option as a T - returns false when the option is not set, throws when it is set to a value
	//! that cannot be read as a T. Only the types specialized below are supported
	template <class T>
	bool TryGetOption(const std::string &name, T &result) const;
	void SetOption(const std::string &name, const Value &value);
};

//! A boolean option - anything that casts to BOOLEAN is accepted
template <>
DUCKDB_API bool ExtendedOpenFileInfo::TryGetOption(const std::string &name, bool &result) const;
//! A string option - VARCHAR and BLOB are read back as-is, other values as their text representation
template <>
DUCKDB_API bool ExtendedOpenFileInfo::TryGetOption(const std::string &name, std::string &result) const;
//! An unsigned integer option - anything that casts to UBIGINT is accepted
template <>
DUCKDB_API bool ExtendedOpenFileInfo::TryGetOption(const std::string &name, idx_t &result) const;
//! A timestamp option - anything that casts to TIMESTAMP is accepted
template <>
DUCKDB_API bool ExtendedOpenFileInfo::TryGetOption(const std::string &name, timestamp_t &result) const;

struct OpenFileInfo {
	OpenFileInfo() = default;
	OpenFileInfo(std::string path_p) // NOLINT: allow implicit conversion from string
	    : path(std::move(path_p)) {
	}

	std::string path;
	std::shared_ptr<ExtendedOpenFileInfo> extended_info;
	optional_idx file_index;

public:
	const ExtendedOpenFileInfo *Indexed() const {
		return extended_info && !extended_info->indexed_by.empty() ? extended_info.get() : nullptr;
	}
	bool operator<(const OpenFileInfo &rhs) const {
		return path < rhs.path;
	}
};

} // namespace duckdb
