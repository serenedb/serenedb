//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/index_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/catalog/entry/table.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "server/parser/parsed_data/create_index_info.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

class BoundColumnRefExpression;

//! The IndexBinder binds indexes and expressions within index statements.
class IndexBinder : public ExpressionBinder {
public:
	IndexBinder(Binder &binder, ClientContext &context);

	std::unique_ptr<Expression> BindKey(std::unique_ptr<ParsedExpression> &key);

	static void InitCreateIndexInfo(LogicalGet &get, CreateIndexInfo &info);

protected:
	BindResult BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth,
	                          bool root_expression = false) override;
	std::string UnsupportedAggregateMessage() override;
};

} // namespace duckdb
