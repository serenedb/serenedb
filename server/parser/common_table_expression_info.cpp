#include "server/parser/common_table_expression_info.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/parser/statement/select.hpp"

namespace duckdb {

CommonTableExpressionInfo::~CommonTableExpressionInfo() {
}

std::unique_ptr<CommonTableExpressionInfo> CommonTableExpressionInfo::Copy() const {
	auto result = std::make_unique<CommonTableExpressionInfo>();
	result->aliases = aliases;
	if (query_node) {
		result->query_node = query_node->Copy();
	}
	for (auto &key : key_targets) {
		result->key_targets.push_back(key->Copy());
	}
	for (auto &agg : payload_aggregates) {
		result->payload_aggregates.push_back(agg->Copy());
	}
	result->materialized = materialized;
	result->is_trigger_generated = is_trigger_generated;
	result->trigger = trigger;
	return result;
}

} // namespace duckdb
