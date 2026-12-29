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

#include "server/formats/arrow/scanner/scan_arrow_ipc.hpp"

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/arrow/ipc/base_stream_reader.hpp"
#include "server/formats/arrow/ipc/stream_factory.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/scanner/ipc_function_data.hpp"
#include "server/formats/arrow/table_schema.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/function.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {
namespace ext_arrow {

struct ScanArrowIPCFunction : ArrowTableFunction {
  static std::unique_ptr<FunctionData> ScanArrowIPCBind(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
    // Create a vector with all the buffers and their sizes
    std::vector<ArrowIPCBuffer> buffers;
    const auto buffer_ptr_list = ListValue::GetChildren(input.inputs[0]);
    buffers.reserve(buffer_ptr_list.size());
    for (auto& buffer_ptr_struct : buffer_ptr_list) {
      auto unpacked = StructValue::GetChildren(buffer_ptr_struct);
      buffers.emplace_back(unpacked[0].GetPointer(),
                           unpacked[1].GetValue<uint64_t>());
    }

    auto stream_factory =
      std::make_shared<BufferIPCStreamFactory>(context, buffers);
    auto res =
      std::make_unique<ArrowIPCFunctionData>(std::move(stream_factory));
    res->IPCFactory().InitReader();
    res->IPCFactory().GetFileSchema(res->schema_root);

    PopulateArrowTableSchema(context, res->arrow_table,
                             res->schema_root.arrow_schema);
    names = StringsToIdentifiers(res->arrow_table.GetNames());
    return_types = res->arrow_table.GetTypes();
    res->all_types = return_types;
    if (return_types.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Provided table/dataframe must have at least one column"));
    }

    return std::move(res);
  }

  static TableFunction Function() {
    child_list_t<LogicalType> make_buffer_struct_children{
      {"ptr", LogicalType::POINTER}, {"size", LogicalType::UBIGINT}};
    TableFunction scan_arrow_ipc_func(
      "scan_arrow_ipc",
      {LogicalType::LIST(LogicalType::STRUCT(make_buffer_struct_children))},
      ArrowScanFunction, ScanArrowIPCBind, ArrowScanInitGlobal,
      ArrowScanInitLocal);

    scan_arrow_ipc_func.cardinality = ArrowScanCardinality;
    scan_arrow_ipc_func.projection_pushdown = true;
    scan_arrow_ipc_func.filter_pushdown = false;
    scan_arrow_ipc_func.filter_prune = false;

    return scan_arrow_ipc_func;
  }
};

void ScanArrowIPC::RegisterReadArrowStream(BuiltinFunctions& loader) {
  auto function = ScanArrowIPCFunction::Function();
  loader.AddFunction(function);
}

}  // namespace ext_arrow
}  // namespace duckdb
