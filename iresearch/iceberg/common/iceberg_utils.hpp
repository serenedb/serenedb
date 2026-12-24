#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/common/file_system.hpp"
#include "iresearch/common/typedefs.hpp"

namespace duckdb {

class IcebergUtils {
public:
	//! Downloads a file fully into a string
	static std::string FileToString(const std::string &path, FileSystem &fs);
	//! Downloads a gz file fully into a string
	static std::string GzFileToString(const std::string &path, FileSystem &fs);
	//! What follows 'location' in a path below it
	static std::optional<std::string_view> RelativeTo(std::string_view location, std::string_view path);
	//! Somewhat hacky function that allows relative paths in iceberg tables to be resolved,
	//! used for the allow_moved_paths debug option which allows us to test with iceberg tables that
	//! were moved without their paths updated
	static std::string GetFullPath(std::string_view iceberg_path, std::string_view recorded_location,
	                               std::string_view recorded_path);
	static idx_t ParseByteSizeOptionallyFormatted(const std::string &input);
	static int64_t AddFileSizeChecked(int64_t total, int64_t file_size_in_bytes);
};

} // namespace duckdb
