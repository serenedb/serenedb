#include "iresearch/planner/operator/logical_connect.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalConnect::LogicalConnect(std::unique_ptr<ConnectInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_CONNECT), info(std::move(info_p)) {
}

LogicalConnect::LogicalConnect(std::unique_ptr<ParseInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_CONNECT),
      info(irs::utils::downCast<ConnectInfo>(std::move(info_p))) {
}

LogicalConnect::~LogicalConnect() = default;

idx_t LogicalConnect::EstimateCardinality(ClientContext &context) {
	return 1;
}

void LogicalConnect::ResolveTypes() {
	types.emplace_back(LogicalType::BOOLEAN);
}

} // namespace duckdb
