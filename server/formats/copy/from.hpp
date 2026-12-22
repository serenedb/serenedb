//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/copy_from.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/formats/copy/options.hpp"
#include "server/function/copy_function.hpp"
#include "server/session/client_context_state.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class CopyNotices : public ClientContextState {
public:
	static constexpr const char *NAME = "copy_notices";

	virtual void Notice(const std::string &message) = 0;
};

struct CopyFromRules {
	CopyFormatOptions options;
	std::string table;
	std::vector<std::string> names;
	std::vector<bool> force_not_null;
	std::vector<bool> force_null;
	std::vector<std::unique_ptr<Expression>> defaults;
	bool protocol = true;
	bool end_marker_stripped = false;

	bool Text() const {
		return options.format == CopyFormat::TEXT;
	}
};

std::unique_ptr<FunctionData> PostgresCopyFromBind(ClientContext &context, CopyFromFunctionBindInput &input,
                                              std::vector<Identifier> &expected_names, std::vector<LogicalType> &expected_types,
                                              CopyFormat format, bool end_marker_stripped);

} // namespace duckdb
