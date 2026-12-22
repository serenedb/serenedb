#pragma once
#include <string>

#include "iresearch/types/identifier.hpp"
namespace duckdb {
struct TriggerTableReferencingInfo {
	Identifier new_table;
	Identifier old_table;
};
} // namespace duckdb
