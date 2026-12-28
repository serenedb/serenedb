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
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

struct IcebergFileScan {
  IcebergFileScan(ClientContext& context, std::string_view builtin,
                  std::string_view name, Value files,
                  std::shared_ptr<TableFunctionInfo> info,
                  table_function_get_multi_file_reader_t reader);

  BoundTableFunction function;
  std::unique_ptr<FunctionData> bind_data;
  std::vector<LogicalType> types;
  std::vector<Identifier> names;
};

}  // namespace duckdb
