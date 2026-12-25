#include "iresearch/planner/operator/logical_drop.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalDrop::LogicalDrop(std::unique_ptr<DropInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DROP), info(std::move(info_p)) {
}

LogicalDrop::LogicalDrop(std::unique_ptr<ParseInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DROP),
      info(irs::utils::downCast<DropInfo>(std::move(info_p))) {
}

LogicalDrop::~LogicalDrop() = default;

idx_t LogicalDrop::EstimateCardinality(ClientContext &context) {
	return 1;
}

void LogicalDrop::ResolveTypes() {
	types.emplace_back(LogicalType::BOOLEAN);
}

} // namespace duckdb
