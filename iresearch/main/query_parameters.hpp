//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/query_parameters.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/result_eagerness.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include <memory>
#include "iresearch/planner/expression/bound_parameter_data.hpp"

namespace duckdb {

class ResultFormat;

struct QueryParameters {
	QueryParameters() = default;
	//! So a caller that wants only a format does not have to spell out the other fields
	explicit QueryParameters(std::shared_ptr<ResultFormat> format_p) : format(std::move(format_p)) {
	}

	//! Arguments for a parameterized statement (may be null)
	optional_ptr<identifier_map_t<BoundParameterData>> statement_args;
	//! FORCED by Query and Execute. AUTO defers to the statement: a statement whose eagerness is
	//! FORCED is still settled at submission
	ResultEagerness result_eagerness = ResultEagerness::AUTO;
	std::shared_ptr<ResultFormat> format;
	bool caller_drives = false;
	bool failure_keeps_block = false;
};

} // namespace duckdb
