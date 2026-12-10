//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/index_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/common/unordered_map.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/planner/expression_binder.hpp"

namespace duckdb {

class BoundColumnRefExpression;

//! The IndexBinder binds indexes and expressions within index statements.
class IndexBinder : public ExpressionBinder {
public:
	IndexBinder(Binder &binder, ClientContext &context);

	unique_ptr<Expression> BindKey(unique_ptr<ParsedExpression> &key);

	static void InitCreateIndexInfo(LogicalGet &get, CreateIndexInfo &info);
	//! Deprecated: the schema is derived from the table the index is created on
	static void InitCreateIndexInfo(LogicalGet &get, CreateIndexInfo &info, const Identifier &schema);

protected:
	BindResult BindExpression(unique_ptr<ParsedExpression> &expr_ptr, idx_t depth,
	                          bool root_expression = false) override;
	string UnsupportedAggregateMessage() override;
};

} // namespace duckdb
