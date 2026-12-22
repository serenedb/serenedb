#pragma once
#include "server/parser/joinref_type.hpp"

namespace duckdb {
struct KeyActions {
	std::string update_action;
	std::string delete_action;
};
} // namespace duckdb
