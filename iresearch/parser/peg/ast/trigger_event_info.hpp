#pragma once
#include "iresearch/common/enums/trigger_type.hpp"
#include "iresearch/common/vector.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {
struct TriggerEventInfo {
	TriggerEventType event_type;
	vector<Identifier> columns;
};
} // namespace duckdb
