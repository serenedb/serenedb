////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/enums/file_compression_type.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"

namespace duckdb {

const FileCompressionType FileCompressionType::AUTO_DETECT =
  FileCompressionType("auto_detect");
const FileCompressionType FileCompressionType::UNCOMPRESSED =
  FileCompressionType("uncompressed");
const FileCompressionType FileCompressionType::GZIP =
  FileCompressionType("gzip");
const FileCompressionType FileCompressionType::ZSTD =
  FileCompressionType("zstd");

// note: the constructors and predicates below use string literals instead of
// the constants above, as they can run during static initialization of globals
// in other translation units (e.g. FileFlags), before the constants are
// initialized
FileCompressionType::FileCompressionType() : compression("uncompressed") {}

FileCompressionType::FileCompressionType(std::string compression_p)
  : compression(std::move(compression_p)) {
  compression = absl::AsciiStrToLower(compression);
  if (compression == "infer" || compression == "auto") {
    compression = "auto_detect";
  } else if (compression == "none" || compression == "null" ||
             compression.empty()) {
    compression = "uncompressed";
  }
}

bool FileCompressionType::IsCompressed() const {
  return !IsUncompressed() && !IsAutoDetect();
}

bool FileCompressionType::IsUncompressed() const {
  return compression == "uncompressed";
}

bool FileCompressionType::IsAutoDetect() const {
  return compression == "auto_detect";
}

const std::string& FileCompressionType::ToString() const { return compression; }

std::string CompressionExtensionFromType(const FileCompressionType& type) {
  if (type == FileCompressionType::GZIP) {
    return ".gz";
  }
  if (type == FileCompressionType::ZSTD) {
    return ".zst";
  }
  throw NotImplementedException(
    "Compression Extension of file compression type is not implemented");
}

bool IsFileCompressed(std::string path, const FileCompressionType& type) {
  auto extension = CompressionExtensionFromType(type);
  std::size_t question_mark_pos = std::string::npos;
  if (!absl::StartsWith(path, "\\\\?\\")) {
    question_mark_pos = path.find('?');
  }
  path = path.substr(0, question_mark_pos);
  if (absl::EndsWith(path, extension)) {
    return true;
  }
  return false;
}

void AppendCompressionExtension(std::string& extension,
                                const FileCompressionType& type) {
  if ((type == FileCompressionType::GZIP ||
       type == FileCompressionType::ZSTD) &&
      !IsFileCompressed(extension, type)) {
    extension += CompressionExtensionFromType(type);
  }
}

}  // namespace duckdb
