#pragma once
#include "iresearch/common/string.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {
struct TriggerTableReferencingInfo {
	Identifier new_table;
	Identifier old_table;
};
} // namespace duckdb
