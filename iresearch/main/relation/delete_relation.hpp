//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/relation/delete_relation.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/relation.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

class DeleteRelation : public Relation {
public:
	DeleteRelation(shared_ptr<ClientContextWrapper> &context, unique_ptr<ParsedExpression> condition,
	               Identifier catalog_name, Identifier schema_name, Identifier table_name);

	vector<ColumnDefinition> columns;
	unique_ptr<ParsedExpression> condition;
	Identifier catalog_name;
	Identifier schema_name;
	Identifier table_name;

public:
	BoundStatement Bind(Binder &binder) override;
	unique_ptr<QueryNode> GetQueryNode() override;
	string GetQuery() override;
	const vector<ColumnDefinition> &Columns() override;
	string ToString(idx_t depth) override;
	bool IsReadOnly() override {
		return false;
	}
};

} // namespace duckdb
