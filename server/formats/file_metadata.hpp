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

#include <memory>
#include <string>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "server/function/set.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

struct FileDescription final : TableFunctionInfo {
  using Describe = std::vector<Value> (*)(FileSystem& fs,
                                          const OpenFileInfo& file);

  FileDescription(child_list_t<LogicalType> columns, Describe describe,
                  std::string extension = {})
    : columns{std::move(columns)},
      describe{describe},
      extension{std::move(extension)} {}

  child_list_t<LogicalType> columns;
  Describe describe;
  std::string extension;
};

TableFunctionSet FileMetadataFunction(
  const char* name, std::shared_ptr<FileDescription> description);

}  // namespace duckdb
