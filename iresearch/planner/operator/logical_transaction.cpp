#include "iresearch/planner/operator/logical_transaction.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalTransaction::LogicalTransaction(std::unique_ptr<TransactionInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_TRANSACTION), info(std::move(info_p)) {
}

LogicalTransaction::LogicalTransaction(std::unique_ptr<ParseInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_TRANSACTION),
      info(irs::utils::downCast<TransactionInfo>(std::move(info_p))) {
}

LogicalTransaction::~LogicalTransaction() = default;

idx_t LogicalTransaction::EstimateCardinality(ClientContext &context) {
	return 1;
}

void LogicalTransaction::ResolveTypes() {
	types.emplace_back(LogicalType::BOOLEAN);
}

} // namespace duckdb
