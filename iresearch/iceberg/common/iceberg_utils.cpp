#include "iresearch/iceberg/common/iceberg_utils.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/gzip_file_system.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/string_util.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <algorithm>

namespace duckdb {

int64_t IcebergUtils::AddFileSizeChecked(int64_t total, int64_t file_size_in_bytes) {
	if (file_size_in_bytes < 0) {
		throw InvalidConfigurationException("Iceberg content file has negative 'file_size_in_bytes': %lld",
		                                    file_size_in_bytes);
	}
	int64_t updated;
	if (!TryAddOperator::Operation(total, file_size_in_bytes, updated)) {
		throw InvalidConfigurationException("Iceberg content file sizes exceed the supported BIGINT range");
	}
	return updated;
}

idx_t IcebergUtils::ParseByteSizeOptionallyFormatted(const std::string &input) {
	idx_t result;
	auto error = StringUtil::TryParseFormattedBytes(input, result);
	if (error.empty()) {
		return result;
	}

	int64_t parsed = 0;
	if (fast_float::from_chars_advanced(input.data(), input.data() + input.size(), parsed,
	                                    fast_float::parse_options {fast_float::chars_format::allow_leading_plus |
	                                                               fast_float::chars_format::skip_white_space})
	        .ec != std::errc {}) {
		throw InvalidConfigurationException("Invalid format for 'write.target-file-size-bytes' (%s), error: %s", input,
		                                    error);
	}
	return parsed;
}

std::string IcebergUtils::FileToString(const std::string &path, FileSystem &fs) {
	// This function is used to read table metadata files (e.g., metadata.json).
	//
	// We intentionally avoid calling GetFileSize() to pre-allocate the result buffer because
	// GetFileSize() triggers a HEAD request on object stores (S3, GCS, etc.), adding an extra
	// round trip on the critical path of queries.
	//
	// Table metadata is typically small (a few KB) and there is only one per query, so
	// progressively reallocating the result string has minimal cost compared to the latency
	// of an additional network request.
	//
	// We read directly into the result string's buffer to avoid an intermediate copy,
	// growing the buffer 2x when space runs out (amortized O(1) per byte).
	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
	std::string result;
	idx_t capacity = 32768;
	idx_t size = 0;
	result.resize(capacity);

	while (true) {
		if (size == capacity) {
			capacity *= 2;
			result.resize(capacity);
		}
		auto bytes_read = handle->Read(&result[size], capacity - size);
		if (bytes_read == 0) {
			break;
		}
		size += bytes_read;
	}
	result.resize(size);
	return result;
}

// Function to decompress a gz file content string
std::string IcebergUtils::GzFileToString(const std::string &path, FileSystem &fs) {
	// Initialize zlib variables
	std::string gzipped_string = FileToString(path, fs);
	return GZipFileSystem::UncompressGZIPString(gzipped_string);
}

std::optional<std::string_view> IcebergUtils::RelativeTo(std::string_view location, std::string_view path) {
	if (absl::ConsumePrefix(&path, absl::StripSuffix(location, "/")) && absl::ConsumePrefix(&path, "/")) {
		return path;
	}
	return std::nullopt;
}

std::string IcebergUtils::GetFullPath(std::string_view iceberg_path, std::string_view recorded_location,
                                      std::string_view recorded_path) {
	if (const auto relative = RelativeTo(recorded_location, recorded_path)) {
		return FileSystem::JoinPath(iceberg_path, *relative);
	}

	const auto lower = absl::AsciiStrToLower(recorded_path);
	const auto start = std::max(lower.rfind("/metadata/") + 1, lower.rfind("/data/") + 1);
	if (start != 0 || absl::StartsWith(lower, "data/") || absl::StartsWith(lower, "metadata/")) {
		return FileSystem::JoinPath(iceberg_path, recorded_path.substr(start));
	}

	throw InvalidConfigurationException("Could not create full path from Iceberg Path (%s) and the relative path (%s)",
	                                    std::string {iceberg_path}, std::string {recorded_path});
}

} // namespace duckdb
