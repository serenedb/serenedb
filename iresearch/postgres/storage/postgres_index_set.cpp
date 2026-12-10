#include "iresearch/postgres/storage/postgres_index_set.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"

#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/postgres/storage/postgres_index_entry.hpp"
#include "iresearch/postgres/storage/postgres_schema_entry.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"

namespace duckdb {

PostgresIndexSet::PostgresIndexSet(PostgresSchemaEntry &schema, unique_ptr<PostgresResultSlice> index_result_p)
    : PostgresInSchemaSet(schema, !index_result_p), index_result(std::move(index_result_p)) {
}

string PostgresIndexSet::GetInitializeQuery(const vector<string> &schemas, const string &index_name) {
	string base_query = R"(
SELECT pg_namespace.oid, tablename, indexname
FROM pg_indexes
JOIN pg_namespace ON (schemaname=nspname)
${CONDITION}
ORDER BY pg_namespace.oid;
)";
	string condition;
	if (schemas.size() > 0) {
		condition += "WHERE pg_namespace.nspname IN (" + PostgresUtils::WriteLiteralsCommaSeparated(schemas) + ")";
		if (!index_name.empty()) {
			condition += " AND indexname=" + PostgresUtils::WriteLiteral(index_name);
		}
	}
	return StringUtil::Replace(base_query, "${CONDITION}", condition);
}

optional_ptr<CatalogEntry> PostgresIndexSet::CreateIndexEntry(PostgresTransaction &transaction, PostgresResult &result,
                                                              idx_t row) {
	auto table_name = result.GetString(row, 1);
	auto index_name = result.GetString(row, 2);
	CreateIndexInfo info;
	info.constraint_type = IndexConstraintType::NONE;
	info.SetQualifiedName(
	    QualifiedName(info.GetQualifiedName().Catalog(), schema.name, info.GetQualifiedName().Name()));
	info.table = Identifier(table_name);
	info.SetIndexName(Identifier(index_name));
	auto index_entry = make_shared_ptr<PostgresIndexEntry>(catalog, schema, info, table_name);
	return CreateEntry(transaction, std::move(index_entry));
}

void PostgresIndexSet::LoadEntries(ClientContext &context, PostgresTransaction &transaction) {
	if (index_result) {
		auto &result = index_result->GetResult();
		for (idx_t row = index_result->start; row < index_result->end; row++) {
			CreateIndexEntry(transaction, result, row);
		}
		index_result.reset();
		return;
	}
	if (PostgresUtils::UseInformationSchemaIntrospection(context)) {
		return;
	}
	auto result = transaction.Query(GetInitializeQuery({schema.name.GetIdentifierName()}));
	if (!result) {
		return;
	}
	auto rows = result->Count();
	for (idx_t row = 0; row < rows; row++) {
		CreateIndexEntry(transaction, *result, row);
	}
}

optional_ptr<CatalogEntry> PostgresIndexSet::ReloadEntry(PostgresTransaction &transaction, const string &index_name) {
	if (PostgresUtils::UseInformationSchemaIntrospection(*transaction.GetContext())) {
		return nullptr;
	}
	auto result = transaction.Query(GetInitializeQuery({schema.name.GetIdentifierName()}, index_name));
	if (!result || result->Count() == 0) {
		return nullptr;
	}
	return CreateIndexEntry(transaction, *result, 0);
}

void PGUnqualifyColumnReferences(ParsedExpression &expr) {
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &colref = expr.Cast<ColumnRefExpression>();
		auto name = std::move(colref.ColumnNamesMutable().back());
		colref.ColumnNamesMutable() = {std::move(name)};
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(expr, PGUnqualifyColumnReferences);
}

string PGGetCreateIndexSQL(CreateIndexInfo &info, TableCatalogEntry &tbl) {
	string sql;
	sql = "CREATE";
	if (info.constraint_type == IndexConstraintType::UNIQUE) {
		sql += " UNIQUE";
	}
	sql += " INDEX ";
	sql += PostgresUtils::QuotePostgresIdentifier(info.GetIndexName().GetIdentifierName());
	sql += " ON ";
	sql += PostgresUtils::QuotePostgresIdentifier(tbl.ParentSchemaName().GetIdentifierName()) + ".";
	sql += PostgresUtils::QuotePostgresIdentifier(tbl.name.GetIdentifierName());
	sql += "(";
	for (idx_t i = 0; i < info.parsed_expressions.size(); i++) {
		if (i > 0) {
			sql += ", ";
		}
		PGUnqualifyColumnReferences(*info.parsed_expressions[i]);
		sql += info.parsed_expressions[i]->ToString();
	}
	sql += ")";
	return sql;
}

optional_ptr<CatalogEntry> PostgresIndexSet::CreateIndex(PostgresTransaction &transaction, CreateIndexInfo &info,
                                                         TableCatalogEntry &table) {
	transaction.Query(PGGetCreateIndexSQL(info, table));
	auto index_entry =
	    make_shared_ptr<PostgresIndexEntry>(schema.ParentCatalog(), schema, info, table.name.GetIdentifierName());
	return CreateEntry(transaction, std::move(index_entry));
}

} // namespace duckdb
