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

#include "iresearch/iceberg/common/iceberg_file_scan.hpp"

#include <utility>

#include "catalog/builtin.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"

namespace duckdb {

IcebergFileScan::IcebergFileScan(ClientContext& context,
                                 std::string_view builtin,
                                 std::string_view name, Value files,
                                 std::shared_ptr<TableFunctionInfo> info,
                                 table_function_get_multi_file_reader_t reader)
  : function{sdb::catalog::Builtins::Get()
               .Get<sdb::catalog::TableFunctionDefinition>(builtin)
               .functions.GetFunctionByArguments(context, {files.type()})} {
  function.SetName(Identifier{name});
  function.function_info = std::move(info);
  function.get_multi_file_reader = reader;
  std::vector<Value> inputs;
  inputs.push_back(std::move(files));
  named_argument_map_t options;
  std::vector<LogicalType> table_types;
  std::vector<Identifier> table_names;
  const TableFunctionRef ref;
  TableFunctionBindInput input{
    .inputs = inputs,
    .named_parameters = options,
    .input_table_types = table_types,
    .input_table_names = table_names,
    .table_function = function,
    .ref = ref,
  };
  bind_data = function.bind(context, input, types, names);
}

}  // namespace duckdb
