#include "server/catalog/catalog.hpp"
#include "server/catalog/permissions.hpp"
#include "server/database/attached_database.hpp"
#include "server/session/client_context.hpp"
#include "server/database/manager.hpp"
#include "server/parser/statement/checkpoint.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/operator/checkpoint.hpp"

namespace duckdb {

BoundStatement Binder::Bind(CheckpointStatement &stmt) {
	Check<StatementRule::Checkpoint>(CheckAs()).Require();
	auto &db_manager = DatabaseManager::Get(context);
	const auto name = stmt.database.empty() ? DatabaseManager::GetDefaultDatabase(context) : stmt.database;
	auto database = db_manager.GetDatabase(context, name);
	if (!database) {
		throw BinderException("Database \"%s\" not found", name.GetIdentifierName());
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
