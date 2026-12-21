#include "iresearch/parser/statement/detach_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_detach.hpp"
#include "iresearch/main/config.hpp"

namespace duckdb {

BoundStatement Binder::Bind(DetachStatement &stmt) {
	Check<StatementRule::Detach>(CheckAs()).Require();
	BoundStatement result;
	if (Catalog::GetEntry(NoCheck, context,
	                      EntryLookupInfo(CatalogType::DATABASE_ENTRY, QualifiedName(stmt.info->name)),
	                      OnEntryNotFound::RETURN_NULL)) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		    ERR_MSG("cannot detach database \"", stmt.info->name.GetIdentifierName(), "\", use DROP DATABASE"));
	}

	result.plan = std::make_unique<LogicalDetach>(std::move(stmt.info));
	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
