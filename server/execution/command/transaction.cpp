#include "server/execution/command/transaction.hpp"

#include "server/session/client_context.hpp"

namespace duckdb {

SourceResultType PhysicalTransaction::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                      OperatorSourceInput &input) const {
	context.client.RunTransactionStatementInternal(*info);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
