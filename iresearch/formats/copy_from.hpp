//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/copy_from.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/formats/copy_options.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/main/client_context_state.hpp"
#include "iresearch/planner/expression.hpp"

namespace duckdb {

class CopyNotices : public ClientContextState {
public:
	static constexpr const char *NAME = "copy_notices";

	virtual void Notice(const string &message) = 0;
};

struct CopyFromRules {
	CopyFormatOptions options;
	string table;
	vector<string> names;
	vector<bool> force_not_null;
	vector<bool> force_null;
	vector<unique_ptr<Expression>> defaults;
	bool protocol = true;
	bool end_marker_stripped = false;

	bool Text() const {
		return options.format == CopyFormat::TEXT;
	}
};

unique_ptr<FunctionData> PostgresCopyFromBind(ClientContext &context, CopyFromFunctionBindInput &input,
                                              vector<Identifier> &expected_names, vector<LogicalType> &expected_types,
                                              CopyFormat format, bool end_marker_stripped);

bool CopyFromKeepsOrder(ClientContext &context, TableCatalogEntry &table);

} // namespace duckdb
