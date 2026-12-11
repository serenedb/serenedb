#include "iresearch/common/enums/physical_operator_type.hpp"

#include <magic_enum/magic_enum.hpp>

namespace duckdb {

// LCOV_EXCL_START
std::string_view PhysicalOperatorToString(PhysicalOperatorType type) {
	switch (type) {
	case PhysicalOperatorType::DELETE_OPERATOR:
		return "DELETE";
	case PhysicalOperatorType::RECURSIVE_CTE:
		return "REC_CTE";
	case PhysicalOperatorType::RECURSIVE_KEY_CTE:
		return "REC_KEY_CTE";
	case PhysicalOperatorType::RECURSIVE_CTE_SCAN:
		return "REC_CTE_SCAN";
	case PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN:
		return "REC_REC_CTE_SCAN";
	default:
		return magic_enum::enum_name(type);
	}
}
// LCOV_EXCL_STOP

} // namespace duckdb
