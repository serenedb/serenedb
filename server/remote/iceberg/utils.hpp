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
#include <string_view>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class IcebergUtils {
 public:
  //! Downloads a file fully into a string
  static std::string FileToString(const std::string& path, FileSystem& fs,
                                  CachingMode caching);
  //! Downloads a gz file fully into a string
  static std::string GzFileToString(const std::string& path, FileSystem& fs,
                                    CachingMode caching);
  //! What follows 'location' in a path below it
  static std::optional<std::string_view> RelativeTo(std::string_view location,
                                                    std::string_view path);
  //! Somewhat hacky function that allows relative paths in iceberg tables to be
  //! resolved, used for the allow_moved_paths debug option which allows us to
  //! test with iceberg tables that were moved without their paths updated
  static std::string GetFullPath(FileSystem& fs, std::string_view iceberg_path,
                                 std::string_view recorded_location,
                                 std::string_view recorded_path);
  static int64_t ParseBytes(std::string_view name, std::string_view text);
  static int64_t AddFileSizeChecked(int64_t total, int64_t file_size_in_bytes);
};

}  // namespace duckdb
