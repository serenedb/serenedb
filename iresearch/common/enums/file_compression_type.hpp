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

#pragma once

#include "iresearch/common/constants.hpp"
#include <string>

namespace duckdb {

//! FileCompressionType represents a file compression scheme by its name (e.g. "gzip"), so extensions can register
//! their own compression filesystems in addition to the built-in ones
class FileCompressionType {
public:
	//! Creates an UNCOMPRESSED compression type
	DUCKDB_API FileCompressionType();
	//! Creates a compression type from a string, normalizing known aliases (e.g. "infer" -> auto detection)
	DUCKDB_API FileCompressionType(std::string compression); // NOLINT: allow implicit conversion from string

	//! Detect the compression type based on the file name
	DUCKDB_API static const FileCompressionType AUTO_DETECT;
	//! No compression
	DUCKDB_API static const FileCompressionType UNCOMPRESSED;
	//! Built-in compression types
	DUCKDB_API static const FileCompressionType GZIP;
	DUCKDB_API static const FileCompressionType ZSTD;

public:
	bool operator==(const FileCompressionType &other) const = default;
	//! Whether this refers to an actual compression scheme (i.e. not uncompressed and not auto-detection)
	DUCKDB_API bool IsCompressed() const;
	DUCKDB_API bool IsUncompressed() const;
	DUCKDB_API bool IsAutoDetect() const;
	//! The canonical (lower-case) name of the compression scheme, e.g. "gzip"
	DUCKDB_API const std::string &ToString() const;

private:
	std::string compression;
};

DUCKDB_API std::string CompressionExtensionFromType(const FileCompressionType &type);

DUCKDB_API bool IsFileCompressed(std::string path, const FileCompressionType &type);

DUCKDB_API void AppendCompressionExtension(std::string &extension, const FileCompressionType &type);

} // namespace duckdb
