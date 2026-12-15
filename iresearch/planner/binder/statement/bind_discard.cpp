#include "iresearch/parser/statement/discard_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_discard.hpp"

namespace duckdb {

BoundStatement Binder::Bind(DiscardStatement &stmt) {
	BoundStatement result;
	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};
	result.plan = std::make_unique<LogicalDiscard>(stmt.target);

	auto &properties = GetStatementProperties();
	properties.requires_valid_transaction = false;
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
