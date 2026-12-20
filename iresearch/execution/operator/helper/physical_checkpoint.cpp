#include "iresearch/execution/operator/helper/physical_checkpoint.hpp"

#include "iresearch/main/client_context.hpp"
#include "iresearch/transaction/transaction_manager.hpp"

namespace duckdb {

SourceResultType PhysicalCheckpoint::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                     OperatorSourceInput &input) const {
	TransactionManager::Get(database).Checkpoint(context.client, force);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
