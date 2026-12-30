////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <optional>
#include <vector>

#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

struct ExtendedOpenFileInfo {
  irs::containers::FlatHashMap<std::string, Value> options;
  optional_idx file_size;
  std::optional<timestamp_t> last_modified;
  std::optional<std::string> etag;
  std::optional<bool> directory;
  std::optional<FileCompressionType> read_compression;
  std::string indexed_by;
  std::optional<uint32_t> indexed_tail;

 public:
  //! Read an option as a T - returns false when the option is not set, throws
  //! when it is set to a value that cannot be read as a T. Only the types
  //! specialized below are supported
  template<typename T>
  bool TryGetOption(const std::string& name, T& result) const;
  void SetOption(const std::string& name, const Value& value);
};

//! A boolean option - anything that casts to BOOLEAN is accepted
template<>
bool ExtendedOpenFileInfo::TryGetOption(const std::string& name,
                                        bool& result) const;
//! A string option - VARCHAR and BLOB are read back as-is, other values as
//! their text representation
template<>
bool ExtendedOpenFileInfo::TryGetOption(const std::string& name,
                                        std::string& result) const;
//! An unsigned integer option - anything that casts to UBIGINT is accepted
template<>
bool ExtendedOpenFileInfo::TryGetOption(const std::string& name,
                                        idx_t& result) const;
//! A timestamp option - anything that casts to TIMESTAMP is accepted
template<>
bool ExtendedOpenFileInfo::TryGetOption(const std::string& name,
                                        timestamp_t& result) const;

struct OpenFileInfo {
  OpenFileInfo() = default;
  OpenFileInfo(
    std::string path_p)  // NOLINT: allow implicit conversion from string
    : path(std::move(path_p)) {}

  std::string path;
  std::shared_ptr<ExtendedOpenFileInfo> extended_info;
  optional_idx file_index;

 public:
  void SetReadCompression(const FileCompressionType& compression);
  const FileCompressionType& ReadCompression() const {
    return extended_info && extended_info->read_compression
             ? *extended_info->read_compression
             : FileCompressionType::AUTO_DETECT;
  }

  const ExtendedOpenFileInfo* Indexed() const {
    return extended_info && !extended_info->indexed_by.empty()
             ? extended_info.get()
             : nullptr;
  }
  bool operator<(const OpenFileInfo& rhs) const { return path < rhs.path; }
};

}  // namespace duckdb
