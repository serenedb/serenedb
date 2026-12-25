#pragma once
#include "iresearch/common/enums/joinref_type.hpp"

namespace duckdb {
struct KeyActions {
	std::string update_action;
	std::string delete_action;
};
} // namespace duckdb
