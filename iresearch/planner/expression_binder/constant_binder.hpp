//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/constant_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/expression_binder.hpp"

namespace duckdb {

//! The Constant binder can bind ONLY constant foldable expressions (i.e. no subqueries, column refs, etc)
class ConstantBinder : public ExpressionBinder {
public:
	ConstantBinder(Binder &binder, ClientContext &context, std::string clause,
	               int column_reference_code = ERRCODE_INVALID_COLUMN_REFERENCE,
	               int subquery_code = ERRCODE_FEATURE_NOT_SUPPORTED);

	//! The location where this binder is used, used for error messages
	std::string clause;
	int column_reference_code;
	int subquery_code;

protected:
	BindResult BindExpression(std::unique_ptr<ParsedExpression> &expr, idx_t depth, bool root_expression = false) override;

	std::string UnsupportedAggregateMessage() override;
};

} // namespace duckdb
