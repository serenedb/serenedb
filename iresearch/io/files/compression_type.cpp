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

#include "iresearch/io/files/file_name_extensions.hpp"
#include "iresearch/io/files/opener_file_system.hpp"
#include "iresearch/io/files/path.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/exception.hpp"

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

std::string_view FilePathWithoutQuery(std::string_view path) {
  if (path.starts_with("http://") || path.starts_with("https://") ||
      path.starts_with("hf://") || path.starts_with("file:/") ||
      path.starts_with("git://")) {
    return path.substr(0, path.find_first_of("?#"));
  }
  return path;
}

std::string_view FileNameForRead(std::string_view path, QueryContext context) {
  if (context.Valid() && path.contains('?') &&
      (path.starts_with("s3://") || path.starts_with("gs://") ||
       path.starts_with("gcs://") || path.starts_with("r2://"))) {
    const auto* files = dynamic_cast<const OpenerFileSystem*>(
      &context.GetClientContext()->file_system);
    if (!files) {
      return path;
    }
    const auto enabled = [opener = files->GetOpener()](const Identifier& key) {
      Value value;
      return FileOpener::TryGetCurrentSetting(opener, key, value) &&
             !value.IsNull() && value.GetValue<bool>();
    };
    if (enabled("s3_enable_deprecated_url_parameters") &&
        !enabled("s3_url_compatibility_mode")) {
      return path.substr(0, path.find('?'));
    }
  }
  return path;
}

namespace {

struct FileNameParts {
  std::string_view path;
  std::string_view format;
  FileCompressionType compression;
};

FileNameParts SplitFileName(std::string_view path) {
  path = FilePathWithoutQuery(path);
  auto authority = path.find("://");
  if (authority != std::string::npos &&
      (Path::IsRemote(path) || path.starts_with("file://")) &&
      path.find('/', authority + 3) == std::string::npos) {
    return {path, {}, {}};
  }
  auto name = path.substr(path.find_last_of("/\\") + 1);
  auto dot = name.rfind('.');
  FileCompressionType compression;
  if (dot != name.npos) {
    const auto ext = name.substr(dot + 1);
    const bool gzip = absl::EqualsIgnoreCase(ext, "gz");
    if (gzip || absl::EqualsIgnoreCase(ext, "zst")) {
      compression =
        gzip ? FileCompressionType::GZIP : FileCompressionType::ZSTD;
      path.remove_suffix(name.size() - dot);
      name = name.substr(0, dot);
      dot = name.rfind('.');
    }
  }
  return {path, dot == name.npos ? std::string_view{} : name.substr(dot + 1),
          std::move(compression)};
}

}  // namespace

FileNameExtensions ParseFileNameExtensions(std::string_view path) {
  auto parts = SplitFileName(path);
  return {absl::AsciiStrToLower(parts.format), std::move(parts.compression)};
}

std::string_view FilePathWithoutCompression(std::string_view path) {
  return SplitFileName(path).path;
}

bool IsFileCompressed(std::string_view path, const FileCompressionType& type) {
  return type.IsCompressed() && SplitFileName(path).compression == type;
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
