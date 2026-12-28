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

#pragma once

#include "server/formats/arrow/writer/column_data_collection_serializer.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {
namespace ext_arrow {

class ArrowStringVectorBuffer : public AuxiliaryDataHolder {
 public:
  explicit ArrowStringVectorBuffer(ArrowIpcBytes buffer_p)
    : buffer(std::move(buffer_p)) {}

 private:
  ArrowIpcBytes buffer;
};

class ToArrowIPCFunction {
 public:
  //! note: this is the number of vectors per chunk
  static constexpr idx_t DEFAULT_CHUNK_SIZE = 120;

  static TableFunction GetFunction();
  static void RegisterToIPCFunction(BuiltinFunctions& loader);

 private:
  static std::unique_ptr<LocalTableFunctionState> InitLocal(
    ExecutionContext& context, TableFunctionInitInput& input,
    GlobalTableFunctionState* global_state);
  static std::unique_ptr<GlobalTableFunctionState> InitGlobal(
    ClientContext& context, TableFunctionInitInput& input);
  static std::unique_ptr<FunctionData> Bind(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names);
  static OperatorResultType Function(ExecutionContext& context,
                                     TableFunctionInput& data_p,
                                     DataChunk& input, DataChunk& output);
  static OperatorFinalizeResultType FunctionFinal(ExecutionContext& context,
                                                  TableFunctionInput& data_p,
                                                  DataChunk& output);
};

}  // namespace ext_arrow
}  // namespace duckdb
