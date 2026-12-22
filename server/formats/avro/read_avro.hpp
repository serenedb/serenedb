//===----------------------------------------------------------------------===//
//                         DuckDB
//
// read_avro.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/formats/multi_file/table_function.hpp"
#include "server/function/set.hpp"
#include "server/function/replacement_scan.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

struct ReadAvro {
	static TableFunction GetSingleFileFunction();
	static TableFunctionMultiFileSettings GetMultiFileSettings();
	static TableFunctionSet GetFunctionSet();
	static std::unique_ptr<TableRef> Replacement(ClientContext &context, ReplacementScanInput &input);
};

} // namespace duckdb
