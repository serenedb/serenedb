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

#include "iresearch/logging/file_system_logger.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/file_system.hpp"

namespace duckdb {

FileSystemLogType::FileSystemLogType() : LogType(NAME, LEVEL, GetLogType()) {
}

// FIXME: Manual JSON strings are not winning any style points
std::string FileSystemLogType::ConstructLogMessage(const FileHandle &handle, std::string_view op, int64_t bytes,
                                                   idx_t pos) {
	return absl::StrCat("{\"fs\":\"", handle.file_system.GetName(), "\",\"path\":\"", handle.path, "\",\"op\":\"", op,
	                    "\",\"bytes\":\"", bytes, "\",\"pos\":\"", pos, "\"}");
}
std::string FileSystemLogType::ConstructLogMessage(const FileHandle &handle, std::string_view op) {
	return absl::StrCat("{\"fs\":\"", handle.file_system.GetName(), "\",\"path\":\"", handle.path, "\",\"op\":\"", op,
	                    "\"}");
}

LogicalType FileSystemLogType::GetLogType() {
	child_list_t<LogicalType> child_list = {
	    {"fs", LogicalType::VARCHAR},   {"path", LogicalType::VARCHAR}, {"op", LogicalType::VARCHAR},
	    {"bytes", LogicalType::BIGINT}, {"pos", LogicalType::BIGINT},
	};
	return LogicalType::STRUCT(child_list);
}

} // namespace duckdb
