#pragma once
#include "iresearch/common/enums/trigger_type.hpp"
#include <vector>

#include "iresearch/common/identifier.hpp"
namespace duckdb {
struct TriggerEventInfo {
	TriggerEventType event_type;
	std::vector<Identifier> columns;
};
} // namespace duckdb
