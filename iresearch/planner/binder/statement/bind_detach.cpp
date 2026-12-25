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
		throw NotImplementedException("cannot detach database \"%s\", use DROP DATABASE",
		                              stmt.info->name.GetIdentifierName());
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
