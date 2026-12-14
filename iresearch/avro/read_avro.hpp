//===----------------------------------------------------------------------===//
//                         DuckDB
//
// read_avro.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/replacement_scan.hpp"
#include "iresearch/function/table_function.hpp"

namespace duckdb {

struct ReadAvro {
	static TableFunction GetSingleFileFunction();
	static TableFunctionMultiFileSettings GetMultiFileSettings();
	static TableFunctionSet GetFunctionSet();
	static std::unique_ptr<TableRef> Replacement(ClientContext &context, ReplacementScanInput &input,
	                                        optional_ptr<ReplacementScanData> data);
};

} // namespace duckdb
