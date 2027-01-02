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
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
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

std::string CompressionExtensionFromType(const FileCompressionType& type) {
  if (type == FileCompressionType::GZIP) {
    return ".gz";
  }
  if (type == FileCompressionType::ZSTD) {
    return ".zst";
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(
      "Compression Extension of file compression type is not implemented"));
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
