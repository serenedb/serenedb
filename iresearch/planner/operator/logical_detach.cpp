#include "iresearch/planner/operator/logical_detach.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalDetach::LogicalDetach(std::unique_ptr<DetachInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DETACH), info(std::move(info_p)) {
}

LogicalDetach::LogicalDetach(std::unique_ptr<ParseInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DETACH),
      info(irs::utils::downCast<DetachInfo>(std::move(info_p))) {
}

LogicalDetach::~LogicalDetach() = default;

idx_t LogicalDetach::EstimateCardinality(ClientContext &context) {
	return 1;
}

void LogicalDetach::ResolveTypes() {
	types.emplace_back(LogicalType::BOOLEAN);
}

} // namespace duckdb
