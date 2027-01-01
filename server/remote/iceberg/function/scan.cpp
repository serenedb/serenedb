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

#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/execution/scan/row_group_reorderer.hpp"
#include "server/formats/multi_file/states.hpp"
#include "server/remote/iceberg/catalog/names.hpp"
#include "server/remote/iceberg/catalog/table.hpp"
#include "server/remote/iceberg/function/functions.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/planning/multi_file_list.hpp"
#include "server/remote/iceberg/planning/multi_file_reader.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kParquet = "parquet_scan";

IcebergScanPlanner& PlannerOf(FunctionData& bind_data) {
  return downCast<IcebergMultiFileList>(
           *downCast<MultiFileBindData>(bind_data).file_list)
    .GetScanPlanner();
}

std::unique_ptr<FunctionData> Bind(ClientContext& context,
                                   TableFunctionBindInput& input,
                                   std::vector<LogicalType>& types,
                                   std::vector<Identifier>& names) {
  auto& info = input.table_function.function_info;
  if (!info) {
    const auto files =
      IcebergMultiFileReader{nullptr}.ParseFileList(input.inputs.front());
    if (files.size() != 1 || files.front().extended_info) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("'", sdb::remote::kIcebergScan,
                              "' only supports single path as input"));
    }
    info = sdb::remote::NamedScan(context, input, files.front().path,
                                  IcebergOptions{input.named_parameters});
  }
  const auto& parquet = sdb::catalog::Builtins::Get()
                          .Get<sdb::catalog::TableFunctionDefinition>(kParquet)
                          .functions;
  return parquet.GetFunctionByOffset(0)->bind(context, input, types, names);
}

virtual_column_map_t VirtualColumns(ClientContext&,
                                    optional_ptr<FunctionData> bind_data) {
  auto& columns = downCast<MultiFileBindData>(*bind_data).virtual_columns;
  columns = sdb::remote::IcebergVirtualColumns(
    PlannerOf(*bind_data).GetMetadata().iceberg_version);
  return columns;
}

void SetScanOrder(ClientContext&, std::unique_ptr<RowGroupOrderOptions> order,
                  optional_ptr<FunctionData> bind_data) {
  PlannerOf(*bind_data).SetScanOrder(std::move(order));
}

bool PushesInto(const FunctionData&, idx_t column) {
  return column != COLUMN_IDENTIFIER_ROW_ID;
}

void SetOptions(TypedKwargs& options) {
  TypedKwargs taken;
  for (const auto& option : options.GetOptions()) {
    if (option.name == "schema") {
      continue;
    }
    taken.Add(option.name, option.type);
    for (const auto& alias : option.aliases) {
      taken.Alias(alias);
    }
  }
  IcebergOptions::AddTo(taken, true);
  options = std::move(taken);
}

}  // namespace

void AddIcebergScan(BuiltinFunctions& loader) {
  auto functions = loader.GetTableFunction(kParquet).functions;
  functions.SetName(sdb::remote::kIcebergScan);
  functions.ApplyToFunctions([](TableFunction& function) {
    function.SetName(sdb::remote::kIcebergScan);
    function.GetSignature().ExtendTypedKwargs(SetOptions);
    function.bind = Bind;
    function.get_multi_file_reader = IcebergMultiFileReader::CreateInstance;
    function.get_virtual_columns = VirtualColumns;
    function.get_partition_stats =
      IcebergMultiFileReader::IcebergGetPartitionStats;
    function.set_scan_order = SetScanOrder;
    function.supports_pushdown_type = PushesInto;
    function.statistics = nullptr;
    function.table_scan_progress = nullptr;
    function.late_materialization = false;
  });
  loader.AddFunction(std::move(functions));
}

}  // namespace duckdb
