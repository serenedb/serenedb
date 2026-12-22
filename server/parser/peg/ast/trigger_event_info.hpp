#pragma once
#include "server/catalog/trigger_type.hpp"
#include <vector>

#include "iresearch/types/identifier.hpp"
namespace duckdb {
struct TriggerEventInfo {
	TriggerEventType event_type;
	std::vector<Identifier> columns;
};
} // namespace duckdb
