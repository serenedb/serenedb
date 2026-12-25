////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <cstring>

#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/query_context.hpp"

namespace duckdb {

struct FileNameExtensions {
	std::string format;
	FileCompressionType compression;
};

DUCKDB_API std::string_view FilePathWithoutQuery(std::string_view path);
DUCKDB_API std::string_view FilePathWithoutCompression(std::string_view path);
DUCKDB_API std::string_view FileNameForRead(std::string_view path, QueryContext context);
DUCKDB_API FileNameExtensions ParseFileNameExtensions(std::string_view path);
DUCKDB_API FileCompressionType DetectFileCompression(std::string_view prefix, bool at_eof = true);

inline FileCompressionType CompressionCandidate(std::string_view path, const FileCompressionType &mode,
                                                QueryContext context, bool anonymous = false) {
	if (!mode.IsAutoDetect() || anonymous) {
		return mode;
	}
	return ParseFileNameExtensions(FileNameForRead(path, context)).compression;
}

struct CompressionProbe {
	FileCompressionType Feed(std::string_view &bytes, bool eof = false) {
		const auto n = std::min(bytes.size(), sizeof(prefix) - size);
		if (n) {
			memcpy(prefix + size, bytes.data(), n);
			bytes.remove_prefix(n);
			size += n;
		}
		return DetectFileCompression(Bytes(), eof);
	}
	std::string_view Bytes() const {
		return {prefix, size};
	}
	char prefix[4];
	size_t size = 0;
};

} // namespace duckdb
