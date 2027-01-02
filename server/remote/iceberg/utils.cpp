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

#include "server/remote/iceberg/utils.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <limits>

#include "iresearch/io/files/gzip_file_system.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

int64_t IcebergUtils::AddFileSizeChecked(int64_t total,
                                         int64_t file_size_in_bytes) {
  if (file_size_in_bytes < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Iceberg content file has negative 'file_size_in_bytes': ",
              file_size_in_bytes));
  }
  int64_t updated;
  if (!TryAddOperator::Operation(total, file_size_in_bytes, updated)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG("Iceberg content file sizes exceed the supported BIGINT range"));
  }
  return updated;
}

int64_t IcebergUtils::ParseBytes(std::string_view name, std::string_view text) {
  uint64_t bytes = 0;
  if (!absl::SimpleAtoi(text, &bytes)) {
    if (const auto error =
          StringUtil::TryParseFormattedBytes(std::string{text}, bytes);
        !error.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("invalid '", name, "': ", error));
    }
  }
  if (bytes > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("'", name, "' is too large"));
  }
  return static_cast<int64_t>(bytes);
}

std::string IcebergUtils::FileToString(const std::string& path, FileSystem& fs,
                                       CachingMode caching) {
  // This function is used to read table metadata files (e.g., metadata.json).
  //
  // We intentionally avoid calling GetFileSize() to pre-allocate the result
  // buffer because GetFileSize() triggers a HEAD request on object stores (S3,
  // GCS, etc.), adding an extra round trip on the critical path of queries.
  //
  // Table metadata is typically small (a few KB) and there is only one per
  // query, so progressively reallocating the result string has minimal cost
  // compared to the latency of an additional network request.
  //
  // We read directly into the result string's buffer to avoid an intermediate
  // copy, growing the buffer 2x when space runs out (amortized O(1) per byte).
  FileOpenFlags flags = FileFlags::FILE_FLAGS_READ;
  flags.SetCachingMode(caching);
  auto handle = fs.OpenFile(path, flags);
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
std::string IcebergUtils::GzFileToString(const std::string& path,
                                         FileSystem& fs, CachingMode caching) {
  // Initialize zlib variables
  std::string gzipped_string = FileToString(path, fs, caching);
  return GZipFileSystem::UncompressGZIPString(gzipped_string);
}

std::optional<std::string_view> IcebergUtils::RelativeTo(
  std::string_view location, std::string_view path) {
  if (!absl::ConsumePrefix(&path, absl::StripSuffix(location, "/")) ||
      !absl::StartsWith(path, "/")) {
    return std::nullopt;
  }
  return path.substr(std::min(path.find_first_not_of('/'), path.size()));
}

std::string IcebergUtils::GetFullPath(FileSystem& fs,
                                      std::string_view iceberg_path,
                                      std::string_view recorded_location,
                                      std::string_view recorded_path) {
  if (const auto relative = RelativeTo(recorded_location, recorded_path)) {
    return fs.JoinPath(iceberg_path, *relative);
  }

  const auto lower = absl::AsciiStrToLower(recorded_path);
  const auto start =
    std::max(lower.rfind("/metadata/") + 1, lower.rfind("/data/") + 1);
  if (start != 0 || absl::StartsWith(lower, "data/") ||
      absl::StartsWith(lower, "metadata/")) {
    return fs.JoinPath(iceberg_path, recorded_path.substr(start));
  }

  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
    ERR_MSG("Could not create full path from Iceberg Path (", iceberg_path,
            ") and the relative path (", recorded_path, ")"));
}

}  // namespace duckdb
