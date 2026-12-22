#pragma once
#include "server/parser/statement/select.hpp"

namespace duckdb {
struct InsertValues {
	bool default_values = false;
	std::unique_ptr<SelectStatement> select_statement;
};
} // namespace duckdb
