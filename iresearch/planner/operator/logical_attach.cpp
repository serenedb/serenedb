#include "iresearch/planner/operator/logical_attach.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalAttach::LogicalAttach(std::unique_ptr<AttachInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_ATTACH), info(std::move(info_p)) {
}

LogicalAttach::LogicalAttach(std::unique_ptr<ParseInfo> info_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_ATTACH),
      info(irs::utils::downCast<AttachInfo>(std::move(info_p))) {
}

LogicalAttach::~LogicalAttach() = default;

idx_t LogicalAttach::EstimateCardinality(ClientContext &context) {
	return 1;
}

void LogicalAttach::ResolveTypes() {
	types.emplace_back(LogicalType::BOOLEAN);
}

} // namespace duckdb
