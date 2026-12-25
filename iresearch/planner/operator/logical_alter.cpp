#include "iresearch/planner/operator/logical_alter.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalAlter::LogicalAlter(std::unique_ptr<AlterInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_ALTER), info(std::move(info_p)) {
}

LogicalAlter::LogicalAlter(std::unique_ptr<ParseInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_ALTER),
      info(irs::utils::downCast<AlterInfo>(std::move(info_p))) {
}

LogicalAlter::~LogicalAlter() = default;

idx_t LogicalAlter::EstimateCardinality(ClientContext &context) {
	return 1;
}

void LogicalAlter::ResolveTypes() {
	types.emplace_back(LogicalType::BOOLEAN);
}

} // namespace duckdb
