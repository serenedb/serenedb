#include "iresearch/common/string_util.hpp"
#include "iresearch/planner/operator/logical_distinct.hpp"

#include <absl/strings/str_join.h>

namespace duckdb {

LogicalDistinct::LogicalDistinct(vector<unique_ptr<Expression>> targets, DistinctType distinct_type)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DISTINCT), distinct_type(distinct_type),
      distinct_targets(std::move(targets)) {
}

InsertionOrderPreservingMap<string> LogicalDistinct::ParamsToString() const {
	auto result = LogicalOperator::ParamsToString();
	if (!distinct_targets.empty()) {
		result["Distinct Targets"] =
		    absl::StrJoin(distinct_targets, "\n", [](string *out, const unique_ptr<Expression> &child) {
			    out->append(child->GetName().GetIdentifierName());
		    });
	}
	SetParamsEstimatedCardinality(result);
	return result;
}

void LogicalDistinct::ResolveTypes() {
	types = children[0]->types;
}

} // namespace duckdb
