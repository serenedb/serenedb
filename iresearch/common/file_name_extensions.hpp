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

#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/file_open_flags.hpp"
#include "iresearch/common/open_file_info.hpp"
#include "iresearch/common/query_context.hpp"

namespace duckdb {

struct FileNameExtensions {
  std::string format;
  FileCompressionType compression;
};

std::string_view FilePathWithoutQuery(std::string_view path);
std::string_view FilePathWithoutCompression(std::string_view path);
std::string_view FileNameForRead(std::string_view path, QueryContext context);
FileNameExtensions ParseFileNameExtensions(std::string_view path);

inline const FileCompressionType& ReadCompression(const OpenFileInfo& file,
                                                  const FileOpenFlags& flags) {
  return flags.Compression().IsAutoDetect() ? file.ReadCompression()
                                            : flags.Compression();
}

inline FileCompressionType CompressionCandidate(std::string_view path,
                                                const FileCompressionType& mode,
                                                QueryContext context,
                                                bool anonymous = false) {
  if (!mode.IsAutoDetect() || anonymous) {
    return mode;
  }
  return ParseFileNameExtensions(FileNameForRead(path, context)).compression;
}

}  // namespace duckdb
