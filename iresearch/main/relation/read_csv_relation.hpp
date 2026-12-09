//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/relation/read_csv_relation.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/operator/csv_scanner/csv_reader_options.hpp"
#include "iresearch/main/relation/table_function_relation.hpp"
#include "iresearch/common/shared_ptr.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {

class ReadCSVRelation : public TableFunctionRelation {
public:
	ReadCSVRelation(const shared_ptr<ClientContext> &context, const vector<string> &csv_files,
	                named_parameter_map_t &&options, string alias = string());

	string alias;

protected:
	void InitializeAlias(const vector<string> &input);

public:
	Identifier GetAlias() override;
};

} // namespace duckdb
