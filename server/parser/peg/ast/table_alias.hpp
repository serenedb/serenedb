#pragma once
#include "iresearch/utils/basics.hpp"

#include "iresearch/types/identifier.hpp"
namespace duckdb {
struct TableAlias {
	Identifier name;
	std::vector<Identifier> column_name_alias;
};
} // namespace duckdb
