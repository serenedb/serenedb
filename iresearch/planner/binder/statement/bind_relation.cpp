#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/relation.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/statement/relation_statement.hpp"

namespace duckdb {

BoundStatement Binder::Bind(RelationStatement &stmt) {
	return stmt.relation->Bind(*this);
}

} // namespace duckdb
