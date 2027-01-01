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

#include <cstdint>
#include <optional>
#include <string>
#include <utility>

namespace duckdb {

//! Identifies a file or an individual deletion-vector blob within a Puffin
//! file. An absent offset identifies an ordinary data or delete file, not every
//! blob at that path.
struct IcebergFileIdentity {
  IcebergFileIdentity(std::string file_path,
                      std::optional<int64_t> content_offset = std::nullopt)
    : file_path(std::move(file_path)), content_offset(content_offset) {}

  bool operator==(const IcebergFileIdentity&) const = default;

  template<typename H>
  friend H AbslHashValue(H state, const IcebergFileIdentity& identity) {
    return H::combine(std::move(state), identity.file_path,
                      identity.content_offset);
  }

  std::string file_path;
  std::optional<int64_t> content_offset;
};

}  // namespace duckdb
