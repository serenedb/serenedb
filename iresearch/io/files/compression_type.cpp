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

#include "iresearch/io/files/compression_type.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include "iresearch/io/files/path.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/string/util.hpp"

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

bool IsFileCompressed(std::string_view path, const FileCompressionType& type) {
  return absl::EndsWith(Path::WithoutQuery(path),
                        CompressionExtensionFromType(type));
}

void AppendCompressionExtension(std::string& extension,
                                const FileCompressionType& type) {
  if ((type == FileCompressionType::GZIP ||
       type == FileCompressionType::ZSTD) &&
      !IsFileCompressed(extension, type)) {
    extension += CompressionExtensionFromType(type);
  }
}

std::string FormatOfPath(std::string_view path) {
  auto name = absl::AsciiStrToLower(path);
  for (const auto& compression :
       {FileCompressionType::GZIP, FileCompressionType::ZSTD}) {
    if (const auto extension = CompressionExtensionFromType(compression);
        absl::EndsWith(name, extension)) {
      name.resize(name.size() - extension.size());
      break;
    }
  }
  const auto dot = name.rfind('.');
  return dot == std::string::npos ? std::string{} : name.substr(dot + 1);
}

}  // namespace duckdb
