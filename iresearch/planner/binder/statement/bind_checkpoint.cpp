#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/parser/statement/checkpoint_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_checkpoint.hpp"

namespace duckdb {

BoundStatement Binder::Bind(CheckpointStatement &stmt) {
	Check<StatementRule::Checkpoint>(CheckAs()).Require();
	auto &db_manager = DatabaseManager::Get(context);
	const auto name = stmt.database.empty() ? DatabaseManager::GetDefaultDatabase(context) : stmt.database;
	auto database = db_manager.GetDatabase(context, name);
	if (!database) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
		                ERR_MSG("Database \"", name.GetIdentifierName(), "\" not found"));
	}

	BoundStatement result;
	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};
	result.plan = std::make_unique<LogicalCheckpoint>(*database, stmt.force);

	auto &properties = GetStatementProperties();
	if (!database->GetCatalog().IsSystemCatalog()) {
		properties.RegisterDBRead(database->GetCatalog(), context);
	}
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
