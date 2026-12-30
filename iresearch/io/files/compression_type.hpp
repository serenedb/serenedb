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

#include <string>
#include <string_view>

#include "iresearch/utils/constants.hpp"

namespace duckdb {

//! FileCompressionType represents a file compression scheme by its name (e.g.
//! "gzip"), so extensions can register their own compression filesystems in
//! addition to the built-in ones
class FileCompressionType {
 public:
  //! note: the constructors and predicates below use string literals instead of
  //! the constants above, as they can run during static initialization of
  //! globals in other translation units (e.g. FileFlags), before the constants
  //! are initialized Creates an UNCOMPRESSED compression type
  FileCompressionType() : compression("uncompressed") {}
  //! Creates a compression type from a string, normalizing known aliases (e.g.
  //! "infer" -> auto detection)
  FileCompressionType(
    std::string compression);  // NOLINT: allow implicit conversion from string

  //! Detect the compression type based on the file name
  static const FileCompressionType AUTO_DETECT;
  //! No compression
  static const FileCompressionType UNCOMPRESSED;
  //! Built-in compression types
  static const FileCompressionType GZIP;
  static const FileCompressionType ZSTD;

 public:
  bool operator==(const FileCompressionType& other) const = default;
  //! Whether this refers to an actual compression scheme (i.e. not uncompressed
  //! and not auto-detection)
  bool IsCompressed() const { return !IsUncompressed() && !IsAutoDetect(); }
  bool IsUncompressed() const { return compression == "uncompressed"; }
  bool IsAutoDetect() const { return compression == "auto_detect"; }
  //! The canonical (lower-case) name of the compression scheme, e.g. "gzip"
  const std::string& ToString() const { return compression; }

 private:
  std::string compression;
};

std::string CompressionExtensionFromType(const FileCompressionType& type);

bool IsFileCompressed(std::string_view path, const FileCompressionType& type);

void AppendCompressionExtension(std::string& extension,
                                const FileCompressionType& type);

std::string FormatOfPath(std::string_view path);

}  // namespace duckdb
