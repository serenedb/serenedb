#include "server/execution/command/checkpoint.hpp"

#include "server/session/client_context.hpp"
#include "server/session/transaction/manager.hpp"

namespace duckdb {

SourceResultType PhysicalCheckpoint::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                     OperatorSourceInput &input) const {
	TransactionManager::Get(database).Checkpoint(context.client, force);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
