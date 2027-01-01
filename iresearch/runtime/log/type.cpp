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

#include "iresearch/runtime/log/type.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/json/document.hpp"

namespace duckdb {
namespace {

std::string FileMessage(const FileHandle& handle, std::string_view op,
                        std::string_view position) {
  return absl::StrCat(
    "{\"fs\":\"", handle.file_system.GetName(),
    "\",\"path\":", JSONStringWriter::EscapedString(handle.path), ",\"op\":\"",
    op, "\"", position, "}");
}

}  // namespace

LogicalType FileSystemLogType::GetLogType() {
  return LogicalType::STRUCT({
    {"fs", LogicalType::VARCHAR},
    {"path", LogicalType::VARCHAR},
    {"op", LogicalType::VARCHAR},
    {"bytes", LogicalType::BIGINT},
    {"pos", LogicalType::BIGINT},
  });
}

std::string FileSystemLogType::ConstructLogMessage(const FileHandle& handle,
                                                   std::string_view op) {
  return FileMessage(handle, op, "");
}

std::string FileSystemLogType::ConstructLogMessage(const FileHandle& handle,
                                                   std::string_view op,
                                                   int64_t bytes,
                                                   uint64_t pos) {
  return FileMessage(
    handle, op,
    absl::StrCat(",\"bytes\":\"", bytes, "\",\"pos\":\"", pos, "\""));
}

}  // namespace duckdb
