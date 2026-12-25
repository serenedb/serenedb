#include "iresearch/planner/operator/logical_disconnect.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalDisconnect::LogicalDisconnect(std::unique_ptr<DisconnectInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DISCONNECT), info(std::move(info_p)) {
}

LogicalDisconnect::LogicalDisconnect(std::unique_ptr<ParseInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DISCONNECT),
      info(irs::utils::downCast<DisconnectInfo>(std::move(info_p))) {
}

LogicalDisconnect::~LogicalDisconnect() = default;

idx_t LogicalDisconnect::EstimateCardinality(ClientContext &context) {
	return 1;
}

void LogicalDisconnect::ResolveTypes() {
	types.emplace_back(LogicalType::BOOLEAN);
}

} // namespace duckdb
