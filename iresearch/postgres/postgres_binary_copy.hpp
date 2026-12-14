//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_binary_copy.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/postgres/postgres_result.hpp"
#include "iresearch/function/copy_function.hpp"

namespace duckdb {

class PostgresBinaryCopyFunction : public CopyFunction {
public:
	PostgresBinaryCopyFunction();

	static std::unique_ptr<FunctionData> PostgresBinaryWriteBind(ClientContext &context, CopyFunctionBindInput &input,
	                                                        const std::vector<Identifier> &names,
	                                                        const std::vector<LogicalType> &sql_types);

	static std::unique_ptr<GlobalFunctionData>
	PostgresBinaryWriteInitializeGlobal(ClientContext &context, FunctionData &bind_data, const std::string &file_path);
	static std::unique_ptr<LocalFunctionData> PostgresBinaryWriteInitializeLocal(ExecutionContext &context,
	                                                                        FunctionData &bind_data_p);
	static void PostgresBinaryWriteSink(ExecutionContext &context, FunctionData &bind_data_p,
	                                    GlobalFunctionData &gstate, LocalFunctionData &lstate, DataChunk &input);
	static void PostgresBinaryWriteCombine(ExecutionContext &context, FunctionData &bind_data,
	                                       GlobalFunctionData &gstate, LocalFunctionData &lstate);
	static void PostgresBinaryWriteFinalize(ClientContext &context, FunctionData &bind_data,
	                                        GlobalFunctionData &gstate);

	static std::unique_ptr<FunctionData> PostgresBinaryReadBind(ClientContext &context, CopyFromFunctionBindInput &info,
	                                                       std::vector<Identifier> &expected_names,
	                                                       std::vector<LogicalType> &expected_types);
};

class PostgresReadBinaryFunction : public TableFunction {
public:
	PostgresReadBinaryFunction();
};

} // namespace duckdb
